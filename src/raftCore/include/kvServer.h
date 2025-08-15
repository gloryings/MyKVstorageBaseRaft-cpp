//
// Created by swx on 23-6-1.
//

#ifndef SKIP_LIST_ON_RAFT_KVSERVER_H
#define SKIP_LIST_ON_RAFT_KVSERVER_H

#include <boost/any.hpp>
#include <boost/archive/binary_iarchive.hpp>
#include <boost/archive/binary_oarchive.hpp>
#include <boost/archive/text_iarchive.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/foreach.hpp>
#include <boost/serialization/export.hpp>
#include <boost/serialization/serialization.hpp>
#include <boost/serialization/unordered_map.hpp>
#include <boost/serialization/vector.hpp>
#include <iostream>
#include <mutex>
#include <unordered_map>
#include "kvServerRPC.pb.h"
#include "raft.h"
#include "skipList.h"

/*
	kvserver是中间组件，负责沟通kvDB和raft节点，其实就是一个raftserver，主要就是和上层kvdv和下层raft节点沟通
	上层的kvDB使用了unordered_map来简单替代，raft节点沟通的话使用了自实现带锁队列，是一个并发的安全队列，类似多生产者-单消费者的结构
	主要流程：
		接收外部客户端请求
		本机内部与raft和kvDB协商如何处理请求
		返回外部响应
*/

// 继承protobuf生成的rpc服务端基类
class KvServer : raftKVRpcProctoc::kvServerRpc {
	private:
		std::mutex m_mtx;
		int m_me;
		std::shared_ptr<Raft> m_raftNode;	//
		std::shared_ptr<LockQueue<ApplyMsg> > applyChan;  // kvServer和raft节点的通信管道
		int m_maxRaftState;                               // snapshot if log grows this big
		
		// Your definitions here.
		std::string m_serializedKVData;  // todo ： 序列化后的kv数据，理论上可以不用，但是目前没有找到特别好的替代方法
		SkipList<std::string, std::string> m_skipList;
		std::unordered_map<std::string, std::string> m_kvDB;	// 目前可能没用了，使用跳表来存储了

		std::unordered_map<int, LockQueue<Op> *> waitApplyCh;	// 临时记录每个 Raft 日志索引（每个request）对应的等待操作管道，用于kvserver和raftnode之间通信，方便并发时的处理
		// index(raft) -> chan  //？？？字段含义   waitApplyCh是一个map，键是int，值是Op类型的管道

		std::unordered_map<std::string, int> m_lastRequestId;  // clientid -> requestID  //一个kV服务器可能连接多个client，记录客户端id和请求序号，组成请求id避免客户端请求重复执行

		// last SnapShot point , raftIndex
		int m_lastSnapShotRaftLogIndex;	//上一次raft快照的最后一个日志索引位置

	public:
		KvServer() = delete;

		KvServer(int me, int maxraftstate, std::string nodeInforFileName, short port);

		void StartKVServer();

		void DprintfKVDB();

		/*
		Client: Append("log", "entry1;")
		Client: Append("log", "entry2;")
		"log" 这个 key 的 value 最后是："entry1;entry2;"
		*/
		void ExecuteAppendOpOnKVDB(Op op);	// 追加内容到旧值后面

		void ExecuteGetOpOnKVDB(Op op, std::string *value, bool *exist);	// 读取键值，

		void ExecutePutOpOnKVDB(Op op);	// 写入键值，直接把一个key和value写到数据库里，进行覆盖写

		void Get(const raftKVRpcProctoc::GetArgs *args,
				raftKVRpcProctoc::GetReply
					*reply);  //将 GetArgs 改为rpc调用的，因为是远程客户端，即服务器宕机对客户端来说是无感的
		/**
		 * 從raft節點中獲取消息  （不要誤以爲是執行【GET】命令）
		 * @param message
		 */
		void GetCommandFromRaft(ApplyMsg message);	// 接收raft节点应用的日志，并应用到上层kv数据库

		bool ifRequestDuplicate(std::string ClientId, int RequestId);	//检查客户端请求是否是重复的（防止多次执行相同写操作）。

		// clerk 使用RPC远程调用
		void PutAppend(const raftKVRpcProctoc::PutAppendArgs *args, raftKVRpcProctoc::PutAppendReply *reply);

		////一直等待raft传来的applyCh
		void ReadRaftApplyCommandLoop();

		// 从快照回复数据
		void ReadSnapShotToInstall(std::string snapshot);
		
		// 将结果发送给等待的RPC引用
		bool SendMessageToWaitChan(const Op &op, int raftIndex);

		// 检查是否需要制作快照，需要的话就向raft之下制作快照
		void IfNeedToSendSnapShotCommand(int raftIndex, int proportion);

		// Handler the SnapShot from kv.rf.applyCh
		void GetSnapShotFromRaft(ApplyMsg message);

		std::string MakeSnapShot();

	public:  // for rpc
		void PutAppend(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::PutAppendArgs *request,
						::raftKVRpcProctoc::PutAppendReply *response, ::google::protobuf::Closure *done) override;

		void Get(google::protobuf::RpcController *controller, const ::raftKVRpcProctoc::GetArgs *request,
				::raftKVRpcProctoc::GetReply *response, ::google::protobuf::Closure *done) override;

		/////////////////serialiazation start ///////////////////////////////
		// notice ： func serialize
	private:
		friend class boost::serialization::access;

		// When the class Archive corresponds to an output archive, the
		// & operator is defined similar to <<.  Likewise, when the class Archive
		// is a type of input archive the & operator is defined similar to >>.
		template <class Archive>
		void serialize(Archive &ar, const unsigned int version)  //这里面写需要序列话和反序列化的字段
		{
			ar &m_serializedKVData;

			// ar & m_kvDB;
			ar &m_lastRequestId;
		}

		std::string getSnapshotData() {
			m_serializedKVData = m_skipList.dump_file();
			std::stringstream ss;
			boost::archive::text_oarchive oa(ss);
			oa << *this;
			m_serializedKVData.clear();
			return ss.str();
		}

		void parseFromString(const std::string &str) {
			std::stringstream ss(str);
			boost::archive::text_iarchive ia(ss);
			ia >> *this;
			m_skipList.load_file(m_serializedKVData);
			m_serializedKVData.clear();
		}

		/////////////////serialiazation end ///////////////////////////////
};

#endif  // SKIP_LIST_ON_RAFT_KVSERVER_H
