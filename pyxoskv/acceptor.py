"""
Paxos Acceptor 服务端实现
使用 Python 自带的 xmlrpc.server
"""
import threading
import logging
from typing import Dict, Optional
from xmlrpc.server import SimpleXMLRPCServer

from .types import BallotNum, Value, PaxosInstanceId, Acceptor, Proposer

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger(__name__)


class Version:
    """
    定义键值记录的一次修改。
    基本上就是一个带锁的 Acceptor。
    """
    def __init__(self):
        self._lock = threading.Lock()
        self.acceptor = Acceptor()

    def acquire_lock(self):
        self._lock.acquire()

    def release_lock(self):
        self._lock.release()


class Versions:
    """存储一条记录的所有版本"""
    def __init__(self):
        self._versions: Dict[int, Version] = {}
        self._lock = threading.Lock()

    def get_version(self, ver: int) -> Version:
        """获取或创建一个版本"""
        with self._lock:
            if ver not in self._versions:
                self._versions[ver] = Version()
            return self._versions[ver]


class KVServer:
    """
    Paxos Acceptor 服务端实现
    处理 Prepare 和 Accept 请求
    """
    
    def __init__(self):
        # 存储: key -> Versions
        self._storage: Dict[str, Versions] = {}
        self._lock = threading.Lock()

    def _get_storage(self, key: str) -> Versions:
        """获取或创建一个 key 的 Versions"""
        with self._lock:
            if key not in self._storage:
                self._storage[key] = Versions()
            return self._storage[key]

    def _get_locked_version(self, id_dict: Dict) -> Version:
        """
        获取指定版本的 Version 对象并锁定
        
        Args:
            id_dict: PaxosInstanceId 的字典表示
        """
        paxos_id = PaxosInstanceId.from_dict(id_dict)
        storage = self._get_storage(paxos_id.key)
        version = storage.get_version(paxos_id.ver)
        version.acquire_lock()
        return version

    def prepare(self, proposer_dict: Dict) -> Dict:
        """
        处理 Prepare 请求
        
        Args:
            proposer_dict: Proposer 的字典表示
            
        Returns:
            Acceptor 的字典表示
        """
        proposer = Proposer.from_dict(proposer_dict)
        logger.info(f"Acceptor: recv Prepare-request: {proposer}")

        version = self._get_locked_version(proposer.id.to_dict())
        try:
            reply = Acceptor(
                last_bal=BallotNum(
                    n=version.acceptor.last_bal.n,
                    proposer_id=version.acceptor.last_bal.proposer_id
                ),
                val=Value(vi64=version.acceptor.val.vi64) if version.acceptor.val else None,
                vbal=BallotNum(
                    n=version.acceptor.vbal.n,
                    proposer_id=version.acceptor.vbal.proposer_id
                ),
            )

            if proposer.bal.ge(version.acceptor.last_bal):
                version.acceptor.last_bal = BallotNum(
                    n=proposer.bal.n,
                    proposer_id=proposer.bal.proposer_id
                )

            logger.info(f"Acceptor: getLockedVersion: {version.acceptor}")
            return reply.to_dict()
        finally:
            version.release_lock()

    def accept(self, proposer_dict: Dict) -> Dict:
        """
        处理 Accept 请求
        
        Args:
            proposer_dict: Proposer 的字典表示
            
        Returns:
            Acceptor 的字典表示
        """
        proposer = Proposer.from_dict(proposer_dict)
        logger.info(f"Acceptor: recv Accept-request: {proposer}")

        version = self._get_locked_version(proposer.id.to_dict())
        try:
            # 创建回复（使用 last_bal 的副本）
            reply = Acceptor(
                last_bal=BallotNum(
                    n=version.acceptor.last_bal.n,
                    proposer_id=version.acceptor.last_bal.proposer_id
                ),
            )

            # 如果 proposer 的 ballot >= acceptor 的 last_bal，则接受
            if proposer.bal.ge(version.acceptor.last_bal):
                version.acceptor.last_bal = BallotNum(
                    n=proposer.bal.n,
                    proposer_id=proposer.bal.proposer_id
                )
                if proposer.val:
                    version.acceptor.val = Value(vi64=proposer.val.vi64)
                version.acceptor.vbal = BallotNum(
                    n=proposer.bal.n,
                    proposer_id=proposer.bal.proposer_id
                )

            return reply.to_dict()
        finally:
            version.release_lock()


class AcceptorServer:
    """Acceptor XMLRPC 服务器包装器"""
    
    BASE_PORT = 3333

    def __init__(self, acceptor_id: int):
        self.acceptor_id = acceptor_id
        self.port = self.BASE_PORT + acceptor_id
        self.server: Optional[SimpleXMLRPCServer] = None
        self._thread: Optional[threading.Thread] = None
        self._kv_server = KVServer()

    def start(self) -> "AcceptorServer":
        """启动 Acceptor 服务器"""
        self.server = SimpleXMLRPCServer(("127.0.0.1", self.port), allow_none=True, logRequests=False)
        self.server.register_instance(self._kv_server)
        
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()
        logger.info(f"Acceptor-{self.acceptor_id} serving on 127.0.0.1:{self.port} ...")
        return self

    def stop(self):
        """停止 Acceptor 服务器"""
        if self.server:
            self.server.shutdown()
            logger.info(f"Acceptor-{self.acceptor_id} stopped")


def serve_acceptors(acceptor_ids: list) -> list:
    """
    启动多个 Acceptor 服务器
    
    Args:
        acceptor_ids: Acceptor ID 列表
        
    Returns:
        AcceptorServer 实例列表
    """
    servers = []
    for aid in acceptor_ids:
        server = AcceptorServer(aid).start()
        servers.append(server)
    return servers
