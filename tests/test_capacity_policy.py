import unittest
from unittest.mock import Mock
from comfy_bridge.capacity import CapacityPolicy,ExclusiveCapacity


class CapacityPolicyTests(unittest.TestCase):
    def test_exclusive_policy_unloads_before_measuring_and_refuses_unknown_memory(self):
        events=[]
        class Client:
            def unload(self):events.append('unload')
        def measure():events.append('measure');return 2000
        ExclusiveCapacity(measure,minimum_free_mib=512)(Client(),'runtime','model')
        self.assertEqual(events,['unload','measure'])
        with self.assertRaisesRegex(RuntimeError,'unavailable'):
            ExclusiveCapacity(lambda:None,minimum_free_mib=512)(Client(),'runtime','model')
    def test_unknown_and_invalid_estimates_fail_closed(self):
        client=Mock()
        for estimate in (None,-1,float('nan'),True,10**1000):
            policy=CapacityPolicy(lambda:10000,lambda *_:estimate,headroom_mib=1000)
            with self.assertRaisesRegex(RuntimeError,'unknown'):policy(client,'runtime','model')
        client.unload.assert_not_called()

    def test_unload_requires_opt_in_and_fresh_sufficient_measurement(self):
        client=Mock()
        denied=CapacityPolicy(lambda:2000,lambda *_:3000,headroom_mib=1000)
        with self.assertRaisesRegex(RuntimeError,'insufficient'):denied(client,'r','m')
        client.unload.assert_not_called()
        values=iter([2000,4100])
        allowed=CapacityPolicy(lambda:next(values),lambda *_:3000,headroom_mib=1000,allow_idle_comfy_unload=True)
        allowed(client,'r','m');client.unload.assert_called_once()
        values=iter([2000,3000])
        with self.assertRaisesRegex(RuntimeError,'remains insufficient'):
            CapacityPolicy(lambda:next(values),lambda *_:3000,headroom_mib=1000,allow_idle_comfy_unload=True)(client,'r','m')


if __name__=='__main__':unittest.main()
