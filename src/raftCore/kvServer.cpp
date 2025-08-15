#include "kvServer.h"

#include <rpcprovider.h>

#include "mprpcconfig.h"

// 打印kv数据库结构，其实就是打印跳表结构
void KvServer::DprintfKVDB() {
	if (!Debug) {
	  return;
	}
	std::lock_guard<std::mutex> lg(m_mtx);
	DEFER {
		// for (const auto &item: m_kvDB) {
		//     DPrintf("[DBInfo ----]Key : %s, Value : %s", &item.first, &item.second);
		// }
		m_skipList.display_list();
	};
}

// 实现Put方法
void KvServer::ExecuteAppendOpOnKVDB(Op op) {
	// if op.IfDuplicate {   //get请求是可重复执行的，因此可以不用判复
	//	return
	// }
	m_mtx.lock();
  
	m_skipList.insert_set_element(op.Key, op.Value);
  
	// if (m_kvDB.find(op.Key) != m_kvDB.end()) {
	//     m_kvDB[op.Key] = m_kvDB[op.Key] + op.Value;
	// } else {
	//     m_kvDB.insert(std::make_pair(op.Key, op.Value));
	// }
	m_lastRequestId[op.ClientId] = op.RequestId;	// 记录这个请求的 RequestId，防止将来遇到重复请求时重复写入。
	m_mtx.unlock();
  
	//    DPrintf("[KVServerExeAPPEND-----]ClientId :%d ,RequestID :%d ,Key : %v, value : %v", op.ClientId, op.RequestId,
	//    op.Key, op.Value)
	DprintfKVDB();
}

// 执行get操作，找到就返回给上层
void KvServer::ExecuteGetOpOnKVDB(Op op, std::string *value, bool *exist) {
	m_mtx.lock();
	*value = "";
	*exist = false;
	if (m_skipList.search_element(op.Key, *value)) {
		*exist = true;
		// *value = m_skipList.se //value已经完成赋值了
	}
	// if (m_kvDB.find(op.Key) != m_kvDB.end()) {
	//     *exist = true;
	//     *value = m_kvDB[op.Key];
	// }
	/*
	为什么要记录 m_lastRequestId？
		在 Raft 场景下，客户端可能因为网络原因重复提交相同的请求
		（比如：发送超时了但其实已经提交成功）。
		记录每个 ClientId 的最近一次 RequestId，可以帮助服务器做到：
		如果同一个 ClientId 的 RequestId 是旧的，可以直接丢弃。
		避免“幂等性”问题（比如一个"扣钱"操作被执行两次）。
		虽然这里只是简单更新，没有做防重逻辑，但打好基础了！
	*/
	m_lastRequestId[op.ClientId] = op.RequestId;
	m_mtx.unlock();

	if (*exist) {
		//                DPrintf("[KVServerExeGET----]ClientId :%d ,RequestID :%d ,Key : %v, value :%v", op.ClientId,
		//                op.RequestId, op.Key, value)
	} else {
		//        DPrintf("[KVServerExeGET----]ClientId :%d ,RequestID :%d ,Key : %v, But No KEY!!!!", op.ClientId,
		//        op.RequestId, op.Key)
	}
	DprintfKVDB();
}

// 实现Put操作
void KvServer::ExecutePutOpOnKVDB(Op op) {
	m_mtx.lock();
	m_skipList.insert_set_element(op.Key, op.Value);
	// m_kvDB[op.Key] = op.Value;
	m_lastRequestId[op.ClientId] = op.RequestId;
	m_mtx.unlock();
  
	//    DPrintf("[KVServerExePUT----]ClientId :%d ,RequestID :%d ,Key : %v, value : %v", op.ClientId, op.RequestId,
	//    op.Key, op.Value)
	DprintfKVDB();
}
 
/*
	处理客户端的get请求
	把客户端的 Get 操作封装成 Op
	通过 Raft 的 Start 发给 Raft，走共识流程
	等 Raft 成功提交后，再执行读取
	保证即使是 Get 操作，也必须是 线性一致的读取
*/
void KvServer::Get(const raftKVRpcProctoc::GetArgs *args, raftKVRpcProctoc::GetReply *reply) {
	Op op;
	op.Operation = "Get";
	op.Key = args->key();
	op.Value = "";
	op.ClientId = args->clientid();
	op.RequestId = args->requestid();
  
	int raftIndex = -1;
	int _ = -1;
	bool isLeader = false;
	m_raftNode->Start(op, &raftIndex, &_, &isLeader);  	// raftIndex：该命令在raft日志中的index
								   					   	// ，虽然是预计（因为还未提交），但是正确情况下是准确的，需要等待leader同步到follower并提交应用
	// 当前kvserver对应的raft节点不是leader,告诉客户端重新去找leader对应的kvserver
	if (!isLeader) {
		reply->set_err(ErrWrongLeader);
		return;
	}
  
	// 申请一个该index对应的临时通信队列，用于raft节点提交y
	// 之所以一个command用一个单独的队列，因为一个command对应一个客户端的请求，需要都有回应
	// 比如同时有 100个 Get、Put，如果都放在一个队列里的话，不知道哪个请求在等哪条日志应用，管理麻烦。
	// 因此一个request==一个command==一个线程(kvserver-client)==一个通信队列（raft-kvserver）
	m_mtx.lock();
  
	if (waitApplyCh.find(raftIndex) == waitApplyCh.end()) {
	  	waitApplyCh.insert(std::make_pair(raftIndex, new LockQueue<Op>()));
	}
	auto chForRaftIndex = waitApplyCh[raftIndex];
  
	m_mtx.unlock();  //直接解锁，等待任务执行完成，不能一直拿锁等待
  
	// timeout
	// 接收raft节点提交的日志，理论上和发给它的op一样
	Op raftCommitOp;
	
	if (!chForRaftIndex->timeOutPop(CONSENSUS_TIMEOUT, &raftCommitOp)) {
		// 读取响应队列超时了，代表长时间raft没有提交
		//        DPrintf("[GET TIMEOUT!!!]From Client %d (Request %d) To Server %d, key %v, raftIndex %d", args.ClientId,
		//        args.RequestId, kv.me, op.Key, raftIndex)
		// todo 2023年06月01日
		int _ = -1;
		bool isLeader = false;
		m_raftNode->GetState(&_, &isLeader);	//重新判断自己的raft是不是leader
	
		if (ifRequestDuplicate(op.ClientId, op.RequestId) && isLeader) {
			// 如果超时，代表raft集群不保证已经commitIndex该日志，但是如果是已经提交过的get请求，并且自己还是leader，是可以再执行的。
			// 不会违反线性一致性，因为是get操作
			std::string value;
			bool exist = false;
			ExecuteGetOpOnKVDB(op, &value, &exist);		//直接从上层kvdb中取出key和value即可
			if (exist) {
				reply->set_err(OK);
				reply->set_value(value);
			} 
			else {
				reply->set_err(ErrNoKey);
				reply->set_value("");
			}
		} 
		else {
			reply->set_err(ErrWrongLeader);  //返回这个，其实就是让clerk换一个节点重试，超时且没办法保证一致性
		}
	} 
	else 
	{
		// raft已经提交了该command（op），并且kvserver成功拿到了，可以正式开始执行了，应用到kvdb中
		//         DPrintf("[WaitChanGetRaftApplyMessage<--]Server %d , get Command <-- Index:%d , ClientId %d, RequestId
		//         %d, Opreation %v, Key :%v, Value :%v", kv.me, raftIndex, op.ClientId, op.RequestId, op.Operation, op.Key,
		//         op.Value)
		// todo 这里还要再次检验的原因：感觉不用检验，因为leader只要正确的提交了，那么提交的日志和收到的日志一定是一样的
		if (raftCommitOp.ClientId == op.ClientId && raftCommitOp.RequestId == op.RequestId) {
			std::string value;
			bool exist = false;
			ExecuteGetOpOnKVDB(op, &value, &exist);
			if (exist) {
				reply->set_err(OK);
				reply->set_value(value);
			} 
			else {
				reply->set_err(ErrNoKey);
				reply->set_value("");
			}
		} 
		else 
		{
			reply->set_err(ErrWrongLeader);		//可能raft节点出异常了，换一个节点试试
			//            DPrintf("[GET ] 不满足：raftCommitOp.ClientId{%v} == op.ClientId{%v} && raftCommitOp.RequestId{%v}
			//            == op.RequestId{%v}", raftCommitOp.ClientId, op.ClientId, raftCommitOp.RequestId, op.RequestId)
		}
	}
	m_mtx.lock();  // todo 這個可以先弄一個defer，因爲刪除優先級並不高，先把rpc發回去更加重要
	// 释放临时申请的通信队列
	auto tmp = waitApplyCh[raftIndex];
	waitApplyCh.erase(raftIndex);
	delete tmp;
	m_mtx.unlock();
}

// kvserver从raft层收到了已经被提交的日志消息ApplyMsg，应用到状态机（kvdb）中
void KvServer::GetCommandFromRaft(ApplyMsg message) {
	Op op;
	op.parseFromString(message.Command);
  
	DPrintf(
		"[KvServer::GetCommandFromRaft-kvserver{%d}] , Got Command --> Index:{%d} , ClientId {%s}, RequestId {%d}, "
		"Opreation {%s}, Key :{%s}, Value :{%s}",
		m_me, message.CommandIndex, &op.ClientId, op.RequestId, &op.Operation, &op.Key, &op.Value);
	if (message.CommandIndex <= m_lastSnapShotRaftLogIndex) {
	  	return;
	}
  
	// State Machine (KVServer solute the duplicate problem)
	// duplicate command will not be exed
	if (!ifRequestDuplicate(op.ClientId, op.RequestId)) {
		// execute command
		if (op.Operation == "Put") {
			ExecutePutOpOnKVDB(op);
		}
		if (op.Operation == "Append") {
			ExecuteAppendOpOnKVDB(op);
		}
		//  kv.lastRequestId[op.ClientId] = op.RequestId  在Executexxx函数里面更新的
	}
	//到这里kvDB已经制作了快照
	if (m_maxRaftState != -1) {
		IfNeedToSendSnapShotCommand(message.CommandIndex, 9);
		//如果raft的log太大（大于指定的比例）就把制作快照
	}
  
	// Send message to the chan of op.ClientId
	SendMessageToWaitChan(op, message.CommandIndex);
  }
  