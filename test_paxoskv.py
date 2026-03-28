"""
PaxosKV 测试
对应 Go 版本中的测试用例
"""
import time
import unittest
import logging

from pyxoskv import (
    BallotNum,
    Value,
    PaxosInstanceId,
    Proposer,
    serve_acceptors,
    ProposerClient,
)

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)


class TestPaxosKV(unittest.TestCase):
    """PaxosKV 测试类"""

    def setUp(self):
        """每个测试前启动服务器"""
        self.acceptor_ids = [0, 1, 2]
        self.servers = serve_acceptors(self.acceptor_ids)
        time.sleep(0.3)  # 等待服务器启动

    def tearDown(self):
        """每个测试后停止服务器"""
        for s in self.servers:
            s.stop()
        time.sleep(0.1)

    def test_case_1_single_proposer(self):
        """
        测试场景 1：单个 Proposer，3 个 Acceptor
        对应 Go 版本的 TestCase1SingleProposer
        """
        logger.info("=== TestCase1: Single Proposer ===")
        
        quorum = 2
        
        # Proposer 尝试设置 i_0 = 10
        val = 10
        paxos_id = PaxosInstanceId(key="i", ver=0)
        
        # Proposer X
        pidx = 10
        px = Proposer(
            id=paxos_id,
            bal=BallotNum(n=0, proposer_id=pidx),
        )
        client_x = ProposerClient(px)
        
        # Phase 1：不会看到其他 ballot 或投票值
        latest_val, higher_bal, err = client_x.phase1([0, 1], quorum)
        self.assertIsNone(err, "应该形成 quorum")
        self.assertIsNone(higher_bal, "不应该看到其他 proposer")
        self.assertIsNone(latest_val, "不应该有投票值")
        
        # 选择新值
        client_x.proposer.val = Value(vi64=val)
        
        # Phase 2
        higher_bal, err = client_x.phase2([0, 1], quorum)
        self.assertIsNone(err, "应该形成 quorum")
        self.assertIsNone(higher_bal, "不应该看到其他 proposer")
        
        logger.info("TestCase1 通过！")

    def test_case_2_double_proposer(self):
        """
        测试场景 2：两个 Proposer X 和 Y
        对应 Go 版本的 TestCase2DoubleProposer
        """
        logger.info("=== TestCase2: Double Proposer ===")
        
        quorum = 2
        
        # 两个 proposer
        pidx = 10
        pidy = 11
        
        paxos_id = PaxosInstanceId(key="i", ver=0)
        
        # Proposer X 在 Acceptor 0, 1 上 prepare，使用 ballot (1, pidx)
        px = Proposer(
            id=paxos_id,
            bal=BallotNum(n=1, proposer_id=pidx),
        )
        client_x = ProposerClient(px)
        latest_val, higher_bal, err = client_x.phase1([0, 1], quorum)
        self.assertIsNone(err)
        self.assertIsNone(higher_bal)
        self.assertIsNone(latest_val)
        
        # Proposer Y 在 Acceptor 1, 2 上 prepare，使用更高的 ballot (2, pidy)
        py = Proposer(
            id=paxos_id,
            bal=BallotNum(n=2, proposer_id=pidy),
        )
        client_y = ProposerClient(py)
        latest_val, higher_bal, err = client_y.phase1([1, 2], quorum)
        self.assertIsNone(err)
        self.assertIsNone(higher_bal)
        self.assertIsNone(latest_val)
        
        # Proposer X 不知道 Y，执行 Phase 2，应该失败
        client_x.proposer.val = Value(vi64=100)
        higher_bal, err = client_x.phase2([0, 1], quorum)
        self.assertIsNotNone(err, "Proposer X 应该失败")
        assert higher_bal is not None, "应该看到更高 ballot"
        self.assertEqual(higher_bal.n, 2)
        self.assertEqual(higher_bal.proposer_id, pidy)
        
        # Proposer Y 有更高 ballot，Phase 2 应该成功
        client_y.proposer.val = Value(vi64=200)
        higher_bal, err = client_y.phase2([1, 2], quorum)
        self.assertIsNone(err, "Proposer Y 应该成功")
        self.assertIsNone(higher_bal)
        
        # Proposer X 重试，使用更高 ballot (3, pidx)
        # 会看到 Y 投票的值
        client_x.proposer.val = None
        client_x.proposer.bal = BallotNum(n=3, proposer_id=pidx)
        latest_val, higher_bal, err = client_x.phase1([0, 1], quorum)
        self.assertIsNone(err)
        self.assertIsNone(higher_bal)
        self.assertIsNotNone(latest_val)
        assert latest_val is not None, "应该看到投票值"
        self.assertEqual(latest_val.vi64, 200)
        
        # Proposer X 提出看到的值，完成 Phase 2
        client_x.proposer.val = latest_val
        higher_bal, err = client_x.phase2([0, 1], quorum)
        self.assertIsNone(err)
        self.assertIsNone(higher_bal)
        
        logger.info("TestCase2 通过！")

    def test_set_and_get(self):
        """
        测试基本的 set 和 get 操作
        对应 Go 版本的 Example_setAndGetByKeyVer
        """
        logger.info("=== Test Set and Get ===")
        
        acceptor_ids = [0, 1, 2]
        
        # 设置 foo_0 = 5
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=5))
        self.assertIsNotNone(v)
        assert v is not None, "应该写入值"
        self.assertEqual(v.vi64, 5)
        
        # 获取 foo_0
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=0),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        self.assertIsNotNone(v)
        assert v is not None, "应该读取到值"
        self.assertEqual(v.vi64, 5)
        
        # 设置 foo_1 = 6
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, Value(vi64=6))
        self.assertIsNotNone(v)
        assert v is not None, "应该写入值"
        self.assertEqual(v.vi64, 6)
        
        # 获取 foo_1
        proposer = Proposer(
            id=PaxosInstanceId(key="foo", ver=1),
            bal=BallotNum(n=0, proposer_id=2),
        )
        client = ProposerClient(proposer)
        v = client.run_paxos(acceptor_ids, None)
        self.assertIsNotNone(v)
        assert v is not None, "应该读取到值"
        self.assertEqual(v.vi64, 6)
        
        logger.info("Set and Get 测试通过！")

    def test_concurrent_writers(self):
        """测试并发写入场景"""
        logger.info("=== Test Concurrent Writers ===")
        
        import threading
        
        acceptor_ids = [0, 1, 2]
        results = []
        
        def writer(proposer_id: int, value: int):
            proposer = Proposer(
                id=PaxosInstanceId(key="concurrent", ver=0),
                bal=BallotNum(n=0, proposer_id=proposer_id),
            )
            client = ProposerClient(proposer)
            v = client.run_paxos(acceptor_ids, Value(vi64=value))
            results.append((proposer_id, v.vi64 if v else None))
        
        # 启动多个并发写入者
        threads = []
        for i in range(5):
            t = threading.Thread(target=writer, args=(i + 10, i + 100))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        # 最终读取值
        proposer = Proposer(
            id=PaxosInstanceId(key="concurrent", ver=0),
            bal=BallotNum(n=0, proposer_id=99),
        )
        client = ProposerClient(proposer)
        final_v = client.run_paxos(acceptor_ids, None)
        
        self.assertIsNotNone(final_v)
        # Paxos 保证最终只有一个值被确定
        logger.info(f"并发写入结果: {results}")
        assert final_v is not None, "应该读取到最终值"
        logger.info(f"最终值: {final_v.vi64}")
        
        # 验证最终值是某个写入者写入的值
        written_values = [v for _, v in results if v is not None]
        self.assertIn(final_v.vi64, written_values)
        
        logger.info("并发写入测试通过！")


class TestBallotNum(unittest.TestCase):
    """测试 BallotNum 比较"""
    
    def test_ge(self):
        """测试 >= 比较"""
        # n 大的更大
        a = BallotNum(n=2, proposer_id=1)
        b = BallotNum(n=1, proposer_id=10)
        self.assertTrue(a.ge(b))
        self.assertFalse(b.ge(a))
        
        # n 相同，proposer_id 大的更大
        a = BallotNum(n=1, proposer_id=10)
        b = BallotNum(n=1, proposer_id=5)
        self.assertTrue(a.ge(b))
        self.assertFalse(b.ge(a))
        
        # 相等
        a = BallotNum(n=1, proposer_id=5)
        b = BallotNum(n=1, proposer_id=5)
        self.assertTrue(a.ge(b))
        self.assertTrue(b.ge(a))


if __name__ == "__main__":
    unittest.main(verbosity=2)
