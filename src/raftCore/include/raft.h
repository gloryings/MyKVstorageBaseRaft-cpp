#ifndef RAFT_H
#define RAFT_H

#include <boost/serialization/string.hpp>
#include <boost/serialization/vector.hpp>
#include <chrono>
#include <cmath>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "ApplyMsg.h"
#include "Persister.h"
#include "boost/any.hpp"
#include "boost/serialization/serialization.hpp"
#include "config.h"
#include "monsoon.h"
#include "raftRpcUtil.h"
#include "util.h"
/// @brief //////////// 网络状态表示  todo：可以在rpc中删除该字段，实际生产中是用不到的.
constexpr int Disconnected =
    0;  // 方便网络分区的时候debug，网络异常的时候为disconnected，只要网络正常就为AppNormal，防止matchIndex[]数组异常减小
constexpr int AppNormal = 1;

///////////////投票状态

constexpr int Killed = 0;
constexpr int Voted = 1;   //本轮已经投过票了
constexpr int Expire = 2;  //投票（消息、竞选者）过期
constexpr int Normal = 3;

class Raft : public raftRpcProctoc::raftRpc{
	private:
		std::mutex m_mtx;
		std::vector<std::shared_ptr<RaftRpcUtil>> m_peers;	// 与其他节点通信工具，每个节点都需维护和其他节点的rpc stub
		std::shared_ptr<Persister> m_persister;				// 持久化模块
		int m_me;	//节点编号

		// 需要持久化的状态
		int m_currentTerm;									// 当前任期
		int m_votedFor;										// 当前任期内投票给哪个候选人
		/*
		// 日志实体
		message LogEntry{
		bytes Command= 1;	//命令或日志的字节数据
		int32 LogTerm = 2;	//任期号，表示最后的所在任期
		int32 LogIndex = 3;	//索引号，表示最后一条日志的索引
		}
		*/
		std::vector<raftRpcProctoc::LogEntry> m_logs;  //// 日志条目数组，包含了状态机要执行的指令集，以及收到领导时的任期号 // 这两个状态所有结点都在维护，易失
		int m_commitIndex;	// 已提交的日志索引，收到leader的appendentries后更新
		int m_lastApplied;  // 已经汇报给状态机（上层应用）的log 的index，始终保持 m_lastApplied <= m_commitIndex，不断更新状态机

		// 这两个状态是由服务器（Leader节点）来维护，易失，用来跟踪每个Follwer的日志复制进度，从而控制日志同步和 commitIndex 的推进。
		/*
		此处涉及到leader向follower同步日志信息
		m_nextIndex[i]：准备发送给 Follower[i] 的下一条日志的索引
			含义：Leader 认为 Follower[i] 下一条应该同步的日志索引
			初始化：m_nextIndex[i] = leader_last_log_index + 1 也就是说：从 Leader 的最新日志下一条开始发
			用途：
			如果 AppendEntries 成功，m_nextIndex[i]++
			如果失败（日志不匹配），m_nextIndex[i]--，回退直到找到匹配项
			不能直接等于m_matchIndex[i]+1是因为失败的时候m_matchIndex[i]不准确了，因此这样是不能保证一致性的
		
		快速回退：
			如果失败（日志不匹配），m_nextIndex[i]--，回退直到找到匹配项。
			快速回退是指当 AppendEntries 失败时，Follower 在回复中提供冲突相关的信息，帮助 Leader 快速跳回“可能匹配”的位置。
			可以通过AppendEntriesReply中携带UpdateNextIndex信息告诉leader冲突存在的位置，帮助leader快速定位下一条发送位置



		m_matchIndex[i]：Follower[i] 上已经和 Leader 匹配的最后一条日志索引
			含义：Leader 认为 Follower[i] 已经拥有的最后一条与自己一致的日志的索引
			初始化：通常设为 0（没有匹配过任何日志）
			用途：
			一旦 AppendEntries 成功，更新为 prevLogIndex + entries.size()
			用来判断哪些日志可以提交（即：判断是否被“多数”复制）

		当candidate变成leader时，会对这两个数组初始化：
			nextIndex[i] = 新 Leader 的最后一条日志索引 + 1
			表示“我准备从这里开始尝试给 Follower 同步日志”
			matchIndex[i] = 0
			表示“我还不知道 Follower 上与我匹配的日志有哪几条”


		*/
		std::vector<int> m_nextIndex;  // 用于leader判断follower从哪个index开始发，这两个状态的下标1开始，因为通常commitIndex和lastApplied从0开始，应该是一个无效的index，因此下标从1开始
		std::vector<int> m_matchIndex;	// follower 上最后匹配的日志索引。
		enum Status { Follower, Candidate, Leader };	// 节点当前状态（Follower/Candidate/Leader）
		// 身份
		Status m_status;

		//lastApplied < commitIndex 时推送 Command   或恢复快照时推送 Snapshot
		//使用自定义的LockQueue，类似多个生产者单消费者结构，符合上层调用多线程结构
		std::shared_ptr<LockQueue<ApplyMsg>> applyChan;  // client从这里取日志（2B），client与raft通信的接口
		// ApplyMsgQueue chan ApplyMsg // raft内部使用的chan，applyChan是用于和服务层交互，最后好像没用上

		//如果 now - m_lastResetElectionTime > HeartBeatTimeout(25) 
		//如果 Leader now - m_lastResetHearBeatTime > ApplyInterval(10)，就会发下一轮心跳。
		// 选举超时，上一次收到有效rpc的时间
		std::chrono::_V2::system_clock::time_point m_lastResetElectionTime;
		// 心跳超时，用于leader，上一次发送心跳包的时间
		std::chrono::_V2::system_clock::time_point m_lastResetHearBeatTime;

		// 2D中用于传入快照点
		// 储存了快照中的最后一个日志的Index和Term，用于恢复follower的日志
		int m_lastSnapshotIncludeIndex;
		int m_lastSnapshotIncludeTerm;

		// 协程
		std::unique_ptr<monsoon::IOManager> m_ioManager = nullptr;

		/*
		        ┌────────────────────┐
        │     RaftNode       │
        ├────────────────────┤
        │ - log              │
        │ - commitIndex      │
        │ - lastApplied      │
        │ - applyChan        │──► 传递 ApplyMsg 给上层状态机（KV）
        │ - nextIndex[]      │
        │ - matchIndex[]     │
        │ - snapshot index   │
        │ - election timer   │
        │ - heartbeat timer  │
        └────────┬───────────┘
                 │
                 ▼
        ┌────────────────────┐
        │ IOManager / 协程调度 │
        └────────────────────┘

		*/
	public:
		void AppendEntries1(const raftRpcProctoc::AppendEntriesArgs *args,raftRpcProctoc::AppendEntriesReply *reply);//日志同步+心跳
		void applierTicker();//定期向状态机写入日志
		bool CondInstallSnapshot(int lastIncludeTerm,int lastIncludeIndex,std::string snapshot);//记录某个时刻的状态
	
		void doElection();//发起选举
		void doHeartBeat();//leader发起心跳
		//每隔一段时机检查睡眠时机内有没有重置定时器，没有则超时了
		//如果有则设置合适睡眠时机：睡眠到重置时机+超时时机
		void electionTimeOutTicker();//监控是否发起选举
	
		std::vector<ApplyMsg>getApplyLogs();//获取应用日志
		int getNewCommandIndex();//获取新命令的索引
		void getPrevLogInfo(int server,int * preindex,int *preterm);//获取当前日志信息
		void GetState(int *term,bool *isLeader);//看当前节点是否是领导节点
		void InstallSnapshot1(const raftRpcProctoc::InstallSnapshotRequest *request,raftRpcProctoc::InstallSnapshotResponse *response);//安装快照
		void leaderHearBeatTicker();//负责查看是否该发送心跳了，如果该发起就执行doHeartBeat。
		void leaderSendSnapShot(int server);//领导节点发送快照
		void leaderUpdateCommitIndex();//领导更新commitIndex
		bool matchLog(int logIndex,int logTerm);//对象index日志是否匹配，用来判断领导节点日志和追随者是否匹配
		void persist();//持久化当前状态
	
		void RequestVote1(const raftRpcProctoc::RequestVoteArgs *args,raftRpcProctoc::RequestVoteReply *reply);//变成候选者请求其他节点投票
		bool UpToDate(int index,int term);//判断当前节点是否有最新日志
		int getLastLogIndex();	//获取最后一个日志条目索引
		int getLastLogTerm();	//获取最后一个日志条目索引
		void getLastLogIndexAndTerm(int *lastLogIndex,int *lastLogTerm);//获取最后一个日志的索引和任期
		int getLogTermFromLogIndex(int logindex);//获取指定日志索引的任期
		int GetRaftStateSize();//获取Raft状态的大小
		int getSlicesIndexFromLogIndex(int logIndex);//将日志索引转换为日志条目在m_logs数组中的位置。
		bool sendRequestVote(int server, std::shared_ptr<raftRpcProctoc::RequestVoteArgs> args, std::shared_ptr<raftRpcProctoc::RequestVoteReply>reply, std::shared_ptr<int>voteNum);//请求其他节点给自己投票
		bool sendAppendEntries(int server, std::shared_ptr<raftRpcProctoc::AppendEntriesArgs>args, std::shared_ptr<raftRpcProctoc::AppendEntriesReply>reply, std::shared_ptr<int>appendNum);//发送追加日志条目
	
		void pushMsgToKvServer(ApplyMsg msg);//给上层Kvserver层发送消息
		void readPersist(std::string data);//读取持久化数据
		std::string persistData();//持久化数据
		void Start(Op command, int *newLogIndex, int *newLogTerm, bool *isLeader);

		// Snapshot the service says it has created a snapshot that has
		// all info up to and including index. this means the
		// service no longer needs the log through (and including)
		// that index. Raft should now trim its log as much as possible.
		// index代表是快照apply应用的index,而snapshot代表的是上层service传来的快照字节流，包括了Index之前的数据
		// 这个函数的目的是把安装到快照里的日志抛弃，并安装快照数据，同时更新快照下标，属于peers自身主动更新，与leader发送快照不冲突
		// 即服务层主动发起请求raft保存snapshot里面的数据，index是用来表示snapshot快照执行到了哪条命令
		void Snapshot(int index, std::string snapshot);

	public:
		// 重写基类方法,因为rpc远程调用真正调用的是这个方法
		//序列化，反序列化等操作rpc框架都已经做完了，因此这里只需要获取值然后真正调用本地方法即可。
		// 各自调用对应的实际实现函数即可
		void AppendEntries(google::protobuf::RpcController *controller, const ::raftRpcProctoc::AppendEntriesArgs *request,
			::raftRpcProctoc::AppendEntriesReply *response, ::google::protobuf::Closure *done) override;
		void InstallSnapshot(google::protobuf::RpcController *controller,
					const ::raftRpcProctoc::InstallSnapshotRequest *request,
					::raftRpcProctoc::InstallSnapshotResponse *response, ::google::protobuf::Closure *done) override;
		void RequestVote(google::protobuf::RpcController *controller, const ::raftRpcProctoc::RequestVoteArgs *request,
				::raftRpcProctoc::RequestVoteReply *response, ::google::protobuf::Closure *done) override;

	public:
		void init(std::vector<std::shared_ptr<RaftRpcUtil>> peers, int me, std::shared_ptr<Persister> persister,
		std::shared_ptr<LockQueue<ApplyMsg>> applyCh);

	private:
		class BoostPersistRaftNode {
			public:
			friend class boost::serialization::access;
			// When the class Archive corresponds to an output archive, the
			// & operator is defined similar to <<.  Likewise, when the class Archive
			// is a type of input archive the & operator is defined similar to >>.
			template <class Archive>
			void serialize(Archive &ar, const unsigned int version) {
				ar &m_currentTerm;
				ar &m_votedFor;
				ar &m_lastSnapshotIncludeIndex;
				ar &m_lastSnapshotIncludeTerm;
				ar &m_logs;
			}
			int m_currentTerm;	//当前raft节点的任期号
			int m_votedFor;		//已投票目标
			int m_lastSnapshotIncludeIndex;	//快照最后一个日志的索引
			int m_lastSnapshotIncludeTerm;	//快照最后一个日志所在任期
			std::vector<std::string> m_logs;	//日志和command
			std::unordered_map<std::string, int> umap;
		};
};

#endif  // RAFT_H