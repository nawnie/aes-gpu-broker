import unittest
from comfy_bridge.shared_order import SharedOrder


def item(number,name):return (number,name,{})


class SharedOrderTests(unittest.TestCase):
    def setUp(self):
        self.now=100;self.order=SharedOrder(clock=lambda:self.now,timeout=10)

    def test_hermes_waits_for_prior_comfy_but_precedes_later_comfy(self):
        pending=[item(1,'old')]
        self.order.enqueue('a'*64,'owner','ticket-a',pending)
        pending.append(item(2,'new'))
        self.assertFalse(self.order.ready('a'*64,pending))
        self.assertEqual(pending[self.order.next_comfy_index(pending)][1],'old')
        pending.pop(0)
        self.assertTrue(self.order.ready('a'*64,pending))
        self.assertIsNone(self.order.next_comfy_index(pending))

    def test_multiple_hermes_tickets_and_intervening_comfy(self):
        self.order.enqueue('a'*64,'a','ticket-a',[])
        pending=[item(1,'middle')]
        self.order.enqueue('b'*64,'b','ticket-b',pending)
        self.assertTrue(self.order.ready('a'*64,pending))
        self.assertFalse(self.order.ready('b'*64,pending))
        self.order.cancel('a'*64)
        self.assertEqual(self.order.next_comfy_index(pending),0)
        pending.clear()
        self.assertTrue(self.order.ready('b'*64,pending))

    def test_public_order_includes_comfy_and_hermes_in_actual_admission_order(self):
        pending=[item(4,'old')]
        self.order.enqueue('a'*64,'a','ticket-a',pending)
        pending.append(item(-10,'middle'))
        self.order.enqueue('b'*64,'b','ticket-b',pending)
        pending.append(item(-20,'new'))
        self.assertEqual(self.order.public_order(pending),[
            {'kind':'comfy','id':'old'}, {'kind':'hermes','id':'ticket-a'},
            {'kind':'comfy','id':'middle'}, {'kind':'hermes','id':'ticket-b'},
            {'kind':'comfy','id':'new'}])

    def test_later_priority_job_does_not_deadlock_prior_work(self):
        pending=[item(10,'old')]
        self.order.enqueue('a'*64,'a','ticket-a',pending)
        pending.append(item(-10,'later-front'))
        self.assertEqual(pending[self.order.next_comfy_index(pending)][1],'old')

    def test_expiry_unblocks_queue_but_renewal_preserves_position(self):
        self.order.enqueue('a'*64,'a','ticket-a',[])
        self.now+=9;self.order.renew('a'*64);self.now+=9
        self.assertIsNone(self.order.next_comfy_index([item(1,'x')]))
        self.now+=2
        self.assertEqual(self.order.next_comfy_index([item(1,'x')]),0)

    def test_duplicate_ticket_conflict_and_idempotent_retry(self):
        self.order.enqueue('a'*64,'a','ticket-a',[])
        self.order.enqueue('a'*64,'a','ticket-a',[item(1,'later')])
        self.assertTrue(self.order.ready('a'*64,[item(1,'later')]))
        with self.assertRaises(RuntimeError):self.order.enqueue('b'*64,'b','ticket-a',[])
        with self.assertRaises(RuntimeError):self.order.enqueue('a'*64,'other','ticket-a',[])

    def test_removing_prior_comfy_unblocks_waiter(self):
        self.order.enqueue('a'*64,'a','ticket-a',[item(1,'cancelled')])
        self.assertTrue(self.order.ready('a'*64,[]))

    def test_duplicate_prompt_identity_fails_closed(self):
        with self.assertRaises(RuntimeError):
            self.order.enqueue('a'*64,'a','ticket-a',[item(1,'same'),item(2,'same')])
