from dispatcher.ledger import DONE, FAILED, ClaimOutcome, Ledger


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


def test_first_claim_wins_second_is_held(aws, settings):
    led = Ledger(aws["ddb"], settings.ledger_table)
    assert led.claim("t1", "w1", 30).outcome is ClaimOutcome.CLAIMED
    assert led.claim("t1", "w2", 30).outcome is ClaimOutcome.HELD


def test_done_task_is_reported_as_duplicate(aws, settings):
    led = Ledger(aws["ddb"], settings.ledger_table)
    led.claim("t1", "w1", 30)
    assert led.complete("t1", "w1") is True
    assert led.get("t1")["status"] == DONE
    assert led.claim("t1", "w2", 30).outcome is ClaimOutcome.ALREADY_DONE
    assert led.claim("t1", "w1", 30).outcome is ClaimOutcome.ALREADY_DONE


def test_expired_lease_can_be_taken_over_and_old_owner_cannot_complete(aws, settings):
    clock = FakeClock()
    led = Ledger(aws["ddb"], settings.ledger_table, clock=clock)
    led.claim("t1", "w1", lease_s=30)
    clock.t += 31  # w1 "crashed"; lease expired
    res = led.claim("t1", "w2", lease_s=30)
    assert res.outcome is ClaimOutcome.CLAIMED and res.attempts == 2
    assert led.complete("t1", "w1") is False  # stale owner rejected
    assert led.complete("t1", "w2") is True


def test_failed_task_can_be_reclaimed(aws, settings):
    led = Ledger(aws["ddb"], settings.ledger_table)
    led.claim("t1", "w1", 30)
    assert led.release_failed("t1", "w1") is True
    assert led.get("t1")["status"] == FAILED
    assert led.claim("t1", "w2", 30).outcome is ClaimOutcome.CLAIMED

# The concurrent-claim race test lives in tests/integration: moto does not lock
# its table, so it cannot model DynamoDB's atomic conditional writes.
