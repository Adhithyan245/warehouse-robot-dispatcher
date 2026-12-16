"""Task ledger: the source of truth for "has this task been done?".

SQS standard queues deliver at least once, so the same task can reach two
workers. Each task row moves through states only via DynamoDB conditional
writes, which are atomic, so exactly one worker can win each transition:

    (no row) --claim--> IN_PROGRESS --complete--> DONE
                 ^            |
                 |          fail
                 +-------- FAILED

A claim carries a lease. If a worker dies mid-pick, its lease expires and
another worker may claim the task, so a crashed robot cannot strand work.
"""
from __future__ import annotations

import enum
import time
from dataclasses import dataclass

from botocore.exceptions import ClientError

IN_PROGRESS, DONE, FAILED = "IN_PROGRESS", "DONE", "FAILED"


class ClaimOutcome(enum.Enum):
    CLAIMED = "claimed"            # you own it; do the work
    ALREADY_DONE = "already_done"  # duplicate delivery; drop the message
    HELD = "held"                  # someone else holds a live lease; retry later


@dataclass
class ClaimResult:
    outcome: ClaimOutcome
    attempts: int = 0


def _conditional_failed(e: ClientError) -> bool:
    return e.response["Error"]["Code"] == "ConditionalCheckFailedException"


class Ledger:
    def __init__(self, ddb_client, table: str, clock=time.time):
        self.ddb = ddb_client
        self.table = table
        self.clock = clock

    def claim(self, task_id: str, owner: str, lease_s: int, meta: dict[str, str] | None = None) -> ClaimResult:
        now = self.clock()
        names = {"#s": "status", "#o": "owner"}
        values = {
            ":inprog": {"S": IN_PROGRESS},
            ":failed": {"S": FAILED},
            ":me": {"S": owner},
            ":now": {"N": f"{now:.3f}"},
            ":lease": {"N": f"{now + lease_s:.3f}"},
            ":one": {"N": "1"},
        }
        set_parts = ["#s = :inprog", "#o = :me", "lease_until = :lease"]
        for i, (k, v) in enumerate((meta or {}).items()):
            names[f"#m{i}"] = k
            values[f":m{i}"] = {"S": str(v)}
            set_parts.append(f"#m{i} = :m{i}")
        try:
            resp = self.ddb.update_item(
                TableName=self.table,
                Key={"task_id": {"S": task_id}},
                UpdateExpression="SET " + ", ".join(set_parts) + " ADD attempts :one",
                ConditionExpression=(
                    "attribute_not_exists(task_id) OR #s = :failed "
                    "OR (#s = :inprog AND lease_until < :now)"
                ),
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
                ReturnValues="ALL_NEW",
            )
            return ClaimResult(ClaimOutcome.CLAIMED, int(resp["Attributes"]["attempts"]["N"]))
        except ClientError as e:
            if not _conditional_failed(e):
                raise
        item = self.get(task_id)
        if item and item["status"] == DONE:
            return ClaimResult(ClaimOutcome.ALREADY_DONE, item["attempts"])
        return ClaimResult(ClaimOutcome.HELD, item["attempts"] if item else 0)

    def complete(self, task_id: str, owner: str) -> bool:
        """Mark DONE. Returns False if we no longer hold the claim (lease lost)."""
        try:
            self.ddb.update_item(
                TableName=self.table,
                Key={"task_id": {"S": task_id}},
                UpdateExpression="SET #s = :done, completed_at = :now, completed_by = :me REMOVE lease_until",
                ConditionExpression="#s = :inprog AND #o = :me",
                ExpressionAttributeNames={"#s": "status", "#o": "owner"},
                ExpressionAttributeValues={
                    ":done": {"S": DONE}, ":inprog": {"S": IN_PROGRESS},
                    ":me": {"S": owner}, ":now": {"N": f"{self.clock():.3f}"},
                },
            )
            return True
        except ClientError as e:
            if _conditional_failed(e):
                return False
            raise

    def release_failed(self, task_id: str, owner: str) -> bool:
        """Give the task back after a failed pick so a retry can claim it."""
        try:
            self.ddb.update_item(
                TableName=self.table,
                Key={"task_id": {"S": task_id}},
                UpdateExpression="SET #s = :failed REMOVE lease_until",
                ConditionExpression="#s = :inprog AND #o = :me",
                ExpressionAttributeNames={"#s": "status", "#o": "owner"},
                ExpressionAttributeValues={":failed": {"S": FAILED}, ":inprog": {"S": IN_PROGRESS}, ":me": {"S": owner}},
            )
            return True
        except ClientError as e:
            if _conditional_failed(e):
                return False
            raise

    def get(self, task_id: str) -> dict | None:
        item = self.ddb.get_item(TableName=self.table, Key={"task_id": {"S": task_id}}, ConsistentRead=True).get("Item")
        if not item:
            return None
        return {
            "task_id": item["task_id"]["S"],
            "status": item["status"]["S"],
            "owner": item.get("owner", {}).get("S"),
            "attempts": int(item.get("attempts", {"N": "0"})["N"]),
            "completed_at": float(item["completed_at"]["N"]) if "completed_at" in item else None,
        }

    def scan_all(self) -> list[dict]:
        out, kwargs = [], {"TableName": self.table}
        while True:
            page = self.ddb.scan(**kwargs)
            for it in page["Items"]:
                out.append({
                    "task_id": it["task_id"]["S"],
                    "status": it["status"]["S"],
                    "attempts": int(it.get("attempts", {"N": "0"})["N"]),
                    "completed_at": float(it["completed_at"]["N"]) if "completed_at" in it else None,
                    "completed_by": it.get("completed_by", {}).get("S"),
                })
            if "LastEvaluatedKey" not in page:
                return out
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
