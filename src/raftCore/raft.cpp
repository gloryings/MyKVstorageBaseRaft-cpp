#include "raft.h"
#include <boost/archive/text_iarchive.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <memory>
#include "config.h"
#include "util.h"

/*
	接收leader发送的日志请求，主要检验用于检查当前日志是否匹配并同步leader的日志到本机。
	先比term，term小于自己拒绝，大于自己三变
	再看prevlogindex是否在自己的日志范围内存在，不在告知leader应该从哪同步
	再判断prevlogindex处的日志是否和自己的日志冲突，冲突的话要求leader往前更新
	相同的话，从prevlogindex+1逐个比对更新，冲突就更新，如果ae中的日志比自己日志少，也不删除自己，只同步有的内容
	不删除自己主要是因为可能是过期的ae(由于rpc网络延迟)，直接删除多余的日志可能会导致已有的日志丢失
*/
void Raft::AppendEntries1(const raftRpcProctoc::AppendEntriesArgs* args, raftRpcProctoc::AppendEntriesReply* reply){
	std::lock_guard<std::mutex> locker(m_mtx);
	reply->set_appstate(AppNormal);  // 能接收到代表网络是正常的

	// Term 检查：如果接收到的 Term 小于当前节点的 Term，拒绝处理
	if (args->term() < m_currentTerm) {
		reply->set_success(false);
		reply->set_term(m_currentTerm);
		reply->set_updatenextindex(-100);
		DPrintf("[func-AppendEntries-rf{%d}] 拒绝了 因为Leader{%d}的term{%v}< rf{%d}.term{%d}\n", m_me, args->leaderid(),
				args->term(), m_me, m_currentTerm);
		return;
	}

	//    Defer ec1([this]() -> void { this->persist(); });
	//    //由于这个局部变量创建在锁之后，因此执行persist的时候应该也是拿到锁的.
	DEFER { persist(); };  //由于这个局部变量创建在锁之后，因此执行persist的时候应该也是拿到锁的.
	if (args->term() > m_currentTerm) {
		// 三变 ,防止遗漏，无论什么时候都是三变
		// DPrintf("[func-AppendEntries-rf{%v} ] 变成follower且更新term 因为Leader{%v}的term{%v}> rf{%v}.term{%v}\n", rf.me,
		// args.LeaderId, args.Term, rf.me, rf.currentTerm)
		m_status = Follower;
		m_currentTerm = args->term();
		m_votedFor = -1;  // 这里设置成-1有意义，如果突然宕机然后上线理论上是可以投票的
		// 这里可不返回，应该改成让改节点尝试接收日志
		// 如果是领导人和candidate突然转到Follower好像也不用其他操作
		// 如果本来就是Follower，那么其term变化，相当于“不言自明”的换了追随的对象，因为原来的leader的term更小，是不会再接收其消息了
	}

	// 如果收到的term与当前节点term还不一致，报错
	myAssert(args->term() == m_currentTerm, format("assert {args.Term == rf.currentTerm} fail"));
	// 如果发生网络分区，那么candidate可能会收到同一个term的leader的消息，要转变为Follower，为了和上面，因此直接写
	// Candidate 在选举过程中遇到合法 Leader，要认怂，老老实实转 Follower。
	m_status = Follower;  // 这里是有必要的，因为如果candidate收到同一个term的leader的AE，需要变成follower
	// term相等
	m_lastResetElectionTime = now();	// 重置选举超时时间

	  //	那么就比较日志，日志有3种情况
	if (args->prevlogindex() > getLastLogIndex()) {
		//日志太新了，拒绝，需要leader逐步向前同步
		reply->set_success(false);
		reply->set_term(m_currentTerm);
		reply->set_updatenextindex(getLastLogIndex() + 1);	//告诉Leader：「你得从我lastLogIndex+1这个地方开始发起」。
		//  DPrintf("[func-AppendEntries-rf{%v}] 拒绝了节点{%v}，因为日志太新,args.PrevLogIndex{%v} >
		//  lastLogIndex{%v}，返回值：{%v}\n", rf.me, args.LeaderId, args.PrevLogIndex, rf.getLastLogIndex(), reply)
		return;
	} else if (args->prevlogindex() < m_lastSnapshotIncludeIndex) {
		// 如果prevlogIndex还没有更上快照，拒绝，因为本地已经没有快照的日志了
		reply->set_success(false);
		reply->set_term(m_currentTerm);
		reply->set_updatenextindex(
			m_lastSnapshotIncludeIndex +
			1);  // todo 如果想直接弄到最新好像不对，因为是从后慢慢往前匹配的，这里不匹配说明后面的都不匹配
		//  DPrintf("[func-AppendEntries-rf{%v}] 拒绝了节点{%v}，因为log太老，返回值：{%v}\n", rf.me, args.LeaderId, reply)
		//  return
	}	

	//	本机日志有那么长，冲突(same index,different term),截断日志
	// 注意：这里目前当args.PrevLogIndex == rf.lastSnapshotIncludeIndex与不等的时候要分开考虑，可以看看能不能优化这块
	// 判断leader的prevLogIndex是否和prevLogTerm是否与自己本地日志一致，
	//"我（Follower）在我的日志里，找到 logIndex 对应的 term，和 Leader 发来的 term 比较，相同就返回 true，否则返回 false。"
	if (matchLog(args->prevlogindex(), args->prevlogterm())) {
		//	todo：	整理logs
		//，不能直接截断，必须一个一个检查，因为发送来的log可能是之前的，直接截断可能导致“取回”已经在follower日志中的条目
		// 那意思是不是可能会有一段发来的AE中的logs中前半是匹配的，后半是不匹配的，这种应该：1.follower如何处理？ 2.如何给leader回复
		// 3. leader如何处理

		/*
		Follower	逐条比对 logs，匹配则跳过，不匹配就覆盖；多出来的新日志就追加。
		Follower 回复	成功：返回 success = true；失败：返回 success = false，并给 Leader 指一个新的 nextIndex。
		Leader	如果失败，调整 nextIndex，往前发更早的日志。直到同步成功。
		*/

		for (int i = 0; i < args->entries_size(); i++) {
			auto log = args->entries(i);	//取出第i条log日志
			if (log.logindex() > getLastLogIndex()) {
				//超过就直接添加日志
				m_logs.push_back(log);
			} else {
				//没超过就比较是否匹配，不匹配再更新，而不是直接截断
				// todo ： 这里可以改进为比较对应logIndex位置的term是否相等，term相等就代表匹配
				//  todo：这个地方放出来会出问题,按理说index相同，term相同，log也应该相同才对
				/*
				因为按照 Raft 的定义：
				如果 index 和 term 相同，那 command 也必须相同。
				否则说明系统出问题了，Leader 乱发日志了，或者磁盘坏了。
				*/
				// rf.logs[entry.Index-firstIndex].Term ?= entry.Term

				if (m_logs[getSlicesIndexFromLogIndex(log.logindex())].logterm() == log.logterm() &&
					m_logs[getSlicesIndexFromLogIndex(log.logindex())].command() != log.command()) {
				//相同位置的log ，其logTerm相等，但是命令却不相同，不符合raft的前向匹配，异常了！
				myAssert(false, format("[func-AppendEntries-rf{%d}] 两节点logIndex{%d}和term{%d}相同，但是其command{%d:%d}   "
										" {%d:%d}却不同！！\n",
										m_me, log.logindex(), log.logterm(), m_me,
										m_logs[getSlicesIndexFromLogIndex(log.logindex())].command(), args->leaderid(),
										log.command()));
				}
				// 相同logindex的logterm不一样的话，需要将follower的logterm进行更新
				if (m_logs[getSlicesIndexFromLogIndex(log.logindex())].logterm() != log.logterm()) {
					//不匹配就更新
					m_logs[getSlicesIndexFromLogIndex(log.logindex())] = log;
				}
			}
		}

		// 错误写法like：  rf.shrinkLogsToIndex(args.PrevLogIndex)
		// rf.logs = append(rf.logs, args.Entries...)
		// 因为可能会收到过期的log！！！ 因此这里是大于等于，过期日志只同步过期日志
		// 这里收到过期Log指的是term符合条件的过期Log，即leader可能没变，只是很久以前的ae由于网络原因延迟到了，这时候如果直接把ae之后全删了就会丢掉已有的log，是不对的
		myAssert(
			getLastLogIndex() >= args->prevlogindex() + args->entries_size(),
			format("[func-AppendEntries1-rf{%d}]rf.getLastLogIndex(){%d} != args.PrevLogIndex{%d}+len(args.Entries){%d}",
				m_me, getLastLogIndex(), args->prevlogindex(), args->entries_size()));
		// if len(args.Entries) > 0 {
		//	fmt.Printf("[func-AppendEntries  rf:{%v}] ] : args.term:%v, rf.term:%v  ,rf.logs的长度：%v\n", rf.me, args.Term,
		// rf.currentTerm, len(rf.logs))
		// }
		if (args->leadercommit() > m_commitIndex) {
			m_commitIndex = std::min(args->leadercommit(), getLastLogIndex());
			// 这个地方不能无脑跟上getLastLogIndex()，因为可能存在args->leadercommit()落后于 getLastLogIndex()的情况
			// 这个意思是Follower 可能还没收到Leader的全部日志（比如 Leader发过来的是中间一段），不能提前提交自己没有的日志
		}

		// 领导会一次发送完所有的日志，保证 Follower 的 lastLogIndex 至少覆盖 commitIndex。
		myAssert(getLastLogIndex() >= m_commitIndex,
				format("[func-AppendEntries1-rf{%d}]  rf.getLastLogIndex{%d} < rf.commitIndex{%d}", m_me,
						getLastLogIndex(), m_commitIndex));
		reply->set_success(true);
		reply->set_term(m_currentTerm);

		//        DPrintf("[func-AppendEntries-rf{%v}] 接收了来自节点{%v}的log，当前lastLogIndex{%v}，返回值：{%v}\n",
		//        rf.me,
		//                args.LeaderId, rf.getLastLogIndex(), reply)

		return;
	}
	else {
		// 优化
		// PrevLogIndex 长度合适，但是不匹配，因此往前寻找 矛盾的term的第一个元素
		// 为什么该term的日志都是矛盾的呢？也不一定都是矛盾的，只是这么优化减少rpc而已
		// ？什么时候term会矛盾呢？很多情况，比如leader接收了日志之后马上就崩溃等等
		reply->set_updatenextindex(args->prevlogindex());
		// 找到args->prevlogindex()所在term的第一个日志，因为认为这个term的所有都有问题
		for (int index = args->prevlogindex(); index >= m_lastSnapshotIncludeIndex; --index) {
			if (getLogTermFromLogIndex(index) != getLogTermFromLogIndex(args->prevlogindex())) {
				reply->set_updatenextindex(index + 1);
				break;
			}
		}
		reply->set_success(false);
		reply->set_term(m_currentTerm);
		// 对UpdateNextIndex待优化  todo  找到符合的term的最后一个
		//        DPrintf("[func-AppendEntries-rf{%v}]
		//        拒绝了节点{%v}，因为prevLodIndex{%v}的args.term{%v}不匹配当前节点的logterm{%v}，返回值：{%v}\n",
		//                rf.me, args.LeaderId, args.PrevLogIndex, args.PrevLogTerm,
		//                rf.logs[rf.getSlicesIndexFromLogIndex(args.PrevLogIndex)].LogTerm, reply)
		//        DPrintf("[func-AppendEntries-rf{%v}] 返回值: reply.UpdateNextIndex从{%v}优化到{%v}，优化了{%v}\n", rf.me,
		//                args.PrevLogIndex, reply.UpdateNextIndex, args.PrevLogIndex - reply.UpdateNextIndex) //
		//                很多都是优化了0
		return;
	}
}

// raft将已提交的日志应用到上层kvserver
/*
日志内容就是客户端请求做的事情本身（Put/Get/Append操作），
Raft 负责复制和提交，
kvserver 负责真正执行，更新自己的键值存储。
*/
void Raft::applierTicker() {
	while (true) {
		m_mtx.lock();
		if (m_status == Leader) {
			DPrintf("[Raft::applierTicker() - raft{%d}]  m_lastApplied{%d}   m_commitIndex{%d}", m_me, m_lastApplied,
					m_commitIndex);
		}
		auto applyMsgs = getApplyLogs();
		m_mtx.unlock();
		//使用匿名函数是因为传递管道的时候不用拿锁
		// todo:好像必须拿锁，因为不拿锁的话如果调用多次applyLog函数，可能会导致应用的顺序不一样
		if (!applyMsgs.empty()) {
			DPrintf("[func- Raft::applierTicker()-raft{%d}] 向kvserver報告的applyMsgs長度爲：{%d}", m_me, applyMsgs.size());
		}
		//推送到队列中，供kvserver读取
		for (auto& message : applyMsgs) {
			applyChan->Push(message);
		}
		// usleep(1000 * ApplyInterval);
		sleepNMilliseconds(ApplyInterval);
	}
}

/*
收到 snapshot ->
如果快照是新的 ->
更新 Raft 的 applied、commit index，剪掉老日志，保存快照 ->
返回 true。
否则（旧快照）-> 返回 false。
*/
bool Raft::CondInstallSnapshot(int lastIncludedTerm, int lastIncludedIndex, std::string snapshot) {
	return true;
	//// Your code here (2D).
	// rf.mu.Lock()
	// defer rf.mu.Unlock()
	// DPrintf("{Node %v} service calls CondInstallSnapshot with lastIncludedTerm %v and lastIncludedIndex {%v} to check
	// whether snapshot is still valid in term %v", rf.me, lastIncludedTerm, lastIncludedIndex, rf.currentTerm)
	//// outdated snapshot
	// if lastIncludedIndex <= rf.commitIndex {
	//	return false
	// }
	//
	// lastLogIndex, _ := rf.getLastLogIndexAndTerm()
	// if lastIncludedIndex > lastLogIndex {
	//	rf.logs = make([]LogEntry, 0)
	// } else {
	//	rf.logs = rf.logs[rf.getSlicesIndexFromLogIndex(lastIncludedIndex)+1:]
	// }
	//// update dummy entry with lastIncludedTerm and lastIncludedIndex
	// rf.lastApplied, rf.commitIndex = lastIncludedIndex, lastIncludedIndex
	//
	// rf.persister.Save(rf.persistData(), snapshot)
	// return true
}

// 选举阶段
/*
+----------------+
|   Follower     |
| (超时未收到心跳)|
+-------+--------+
        |
        | 选举超时
        v
+----------------+
|   Candidate    |
| term += 1      |
| 投自己一票     |
| 重置选举超时器 |
+-------+--------+
        |
        | 发送 RequestVote RPC 给其他节点
        v
+-----------------------------------------------+
| 每个节点收到后：                              |
|                                               |
| - 如果 term 落后：拒绝                        |
| - 如果 term 更新：更新 term，转Follower (Raft中Term是绝对权威！只要看到更大的Term，就必须更新，并重新投票判断。没有"死忠"。)       |
| - 如果日志更新（lastLogTerm, lastLogIndex 比较）|
|    → 给票                                      |
| - 否则拒绝投票                                |
+-----------------------------------------------+
        |
        | 收集投票
        v
+--------------------------------+
| 得到大多数票 (n/2 + 1)         |
|                                |
| → 成为 Leader                  |
+--------------------------------+
        |
        | 发送心跳 (空AppendEntries RPC)
        v
+----------------+
|    Leader      |
|  正常工作中    |
+----------------+

上述的选举保证了选出的leader是term和logindex最新的
*/
void Raft::doElection() {
	std::lock_guard<std::mutex> g(m_mtx);
  
	if (m_status == Leader) {
	  	// fmt.Printf("[       ticker-func-rf(%v)              ] is a Leader,wait the  lock\n", rf.me)
	}
	// fmt.Printf("[       ticker-func-rf(%v)              ] get the  lock\n", rf.me)
  
	if (m_status != Leader) {
		DPrintf("[       ticker-func-rf(%d)              ]  选举定时器到期且不是leader，开始选举 \n", m_me);
		//当选举的时候定时器超时就必须重新选举，不然没有选票就会一直卡主
		//重竞选超时，term也会增加的
		m_status = Candidate;
		///开始新一轮的选举
		m_currentTerm += 1;
		m_votedFor = m_me;  //即是自己给自己投，也避免candidate给同辈的candidate投
		persist();	//持久化投票操作，避免崩了后忘记了自己给谁投票
		//shared_ptr 本身拷贝和析构是线程安全的，但它指向的内容不是！
		std::shared_ptr<int> votedNum = std::make_shared<int>(1);  // 使用 make_shared 函数初始化 !! 亮点，使用时需要加锁保证竞争
		//	重新设置定时器
		m_lastResetElectionTime = now();
		//	发布RequestVote RPC
		for (int i = 0; i < m_peers.size(); i++) {
			if (i == m_me) {
				continue;
			}
			int lastLogIndex = -1, lastLogTerm = -1;
			getLastLogIndexAndTerm(&lastLogIndex, &lastLogTerm);  //获取最后一个log的term和下标
	
			std::shared_ptr<raftRpcProctoc::RequestVoteArgs> requestVoteArgs =
				std::make_shared<raftRpcProctoc::RequestVoteArgs>();
			requestVoteArgs->set_term(m_currentTerm);
			requestVoteArgs->set_candidateid(m_me);
			requestVoteArgs->set_lastlogindex(lastLogIndex);
			requestVoteArgs->set_lastlogterm(lastLogTerm);
			auto requestVoteReply = std::make_shared<raftRpcProctoc::RequestVoteReply>();
	
			//使用开线程的方式避免主线程卡死、且在子线程里不用拿锁
	
			std::thread t(&Raft::sendRequestVote, this, i, requestVoteArgs, requestVoteReply,
						votedNum);  // 创建新线程并执行b函数，并传递参数
			t.detach();// 主线程不必等待t结束，避免阻塞主线程
		}
	}
}

/*
保持 Leader 活跃	避免其他节点误判 Leader 挂了。
修复 follower 的日志	通过日志/快照同步，让大家保持一致。
维护整个 Raft 系统的健康	确保 commitIndex 不断推进，防止脑裂。
*/
void Raft::doHeartBeat() {
	std::lock_guard<std::mutex> g(m_mtx);
  
	if (m_status == Leader) {
		DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了且拿到mutex，开始发送AE\n", m_me);
		auto appendNums = std::make_shared<int>(1);  //正确返回的节点的数量，超过半数提交
	
		//对Follower（除了自己外的所有节点发送AE）
		// todo 这里肯定是要修改的，最好使用一个单独的goruntime来负责管理发送log，因为后面的log发送涉及优化之类的
		//最少要单独写一个函数来管理，而不是在这一坨
		for (int i = 0; i < m_peers.size(); i++) {
			if (i == m_me) {
				continue;
			}
			DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了 index:{%d}\n", m_me, i);
			myAssert(m_nextIndex[i] >= 1, format("rf.nextIndex[%d] = {%d}", i, m_nextIndex[i]));
			//日志压缩加入后要判断是发送快照还是发送AE
			// 如果领导者发送个追随者的 nextIndex 小于快照的最后一条日志索引 m_lastSnapshotIncludeIndex：
			if (m_nextIndex[i] <= m_lastSnapshotIncludeIndex) {
			//                        DPrintf("[func-ticker()-rf{%v}]rf.nextIndex[%v] {%v} <=
			//                        rf.lastSnapshotIncludeIndex{%v},so leaderSendSnapShot", rf.me, i, rf.nextIndex[i],
			//                        rf.lastSnapshotIncludeIndex)
				std::thread t(&Raft::leaderSendSnapShot, this, i);  // 创建新线程并执行b函数，并传递参数
				t.detach();
				continue;
			}
			//构造发送值
			int preLogIndex = -1;
			int PrevLogTerm = -1;
			// 将preLogIndex变成m_nextIndex[i-1]，PrevLogTerm为对应的term
			// 如果是从头发的话，就变成快照的最后一个term和index
			getPrevLogInfo(i, &preLogIndex, &PrevLogTerm);
			std::shared_ptr<raftRpcProctoc::AppendEntriesArgs> appendEntriesArgs =
				std::make_shared<raftRpcProctoc::AppendEntriesArgs>();
			appendEntriesArgs->set_term(m_currentTerm);
			appendEntriesArgs->set_leaderid(m_me);
			appendEntriesArgs->set_prevlogindex(preLogIndex);
			appendEntriesArgs->set_prevlogterm(PrevLogTerm);
			appendEntriesArgs->clear_entries();
			appendEntriesArgs->set_leadercommit(m_commitIndex);
			// 不是从头发日志，从preLogIndex开始发
			if (preLogIndex != m_lastSnapshotIncludeIndex) {
				for (int j = getSlicesIndexFromLogIndex(preLogIndex) + 1; j < m_logs.size(); ++j) {
					raftRpcProctoc::LogEntry* sendEntryPtr = appendEntriesArgs->add_entries();
					*sendEntryPtr = m_logs[j];  //=是可以点进去的，可以点进去看下protobuf如何重写这个的
				}
			} 
			// 刚好是快照的下一个，则将所有的log都发过去
			else {
			for (const auto& item : m_logs) {
				raftRpcProctoc::LogEntry* sendEntryPtr = appendEntriesArgs->add_entries();
				*sendEntryPtr = item;  //=是可以点进去的，可以点进去看下protobuf如何重写这个的
			}
			}
			int lastLogIndex = getLastLogIndex();
			// leader对每个节点发送的日志长短不一，但是都保证从prevIndex发送直到最后
			myAssert(appendEntriesArgs->prevlogindex() + appendEntriesArgs->entries_size() == lastLogIndex,
					format("appendEntriesArgs.PrevLogIndex{%d}+len(appendEntriesArgs.Entries){%d} != lastLogIndex{%d}",
							appendEntriesArgs->prevlogindex(), appendEntriesArgs->entries_size(), lastLogIndex));
			//构造返回值
			const std::shared_ptr<raftRpcProctoc::AppendEntriesReply> appendEntriesReply =
				std::make_shared<raftRpcProctoc::AppendEntriesReply>();
			appendEntriesReply->set_appstate(Disconnected);
	
			std::thread t(&Raft::sendAppendEntries, this, i, appendEntriesArgs, appendEntriesReply,
						appendNums);  // 创建新线程并执行b函数，并传递参数
			t.detach();
		}
		m_lastResetHearBeatTime = now();  // leader发送心跳时间重置
	}
}

// 检测选举超时， 触发新一轮选举
/*
在死循环中，首先计算距离下一次超时应该睡眠的时间suitableSleep Timer，然后睡眠这段时间，醒来后查看睡眠的这段时间选举的超时定时器是否触发，如果没有触发也就是最后的if中没有重置定时器，代表此时没有领导节点存在，所以触发选举。
“选举超时定时器是否触发”的触发(重置)条件是：收到leader发来的AppendEntryRPC(日志同步和心跳)、给其他节点选举投票。
在死循环中，首先计算距离上次重置选举计时器的时间加上随机化的选举超时时间，然后线程根据这个时间决定是否睡眠。若超时时间未到，线程进入睡眠状态，若在此期间选举计时器被重置，则继续循环。若超时时间已到，调用doElection()函数启动领导的选举过程。
*/
void Raft::electionTimeOutTicker() {
	// Check if a Leader election should be started.
	while (true) {
		/**
		 * 如果不睡眠，那么对于leader，这个函数会一直空转，浪费cpu。且加入协程之后，空转会导致其他协程无法运行，对于时间敏感的AE，会导致心跳无法正常发送导致异常
		 */
		while (m_status == Leader) {
			usleep(
				HeartBeatTimeout);  //定时时间没有严谨设置，因为HeartBeatTimeout比选举超时一般小一个数量级，因此就设置为HeartBeatTimeout了
		}
		std::chrono::duration<signed long int, std::ratio<1, 1000000000>> suitableSleepTime{};	// 合适的休眠时间，纳秒级别
		std::chrono::system_clock::time_point wakeTime{};	//记录时间节点
		{
			m_mtx.lock();	//加锁使用m_lastResetElectionTime
			wakeTime = now();
			//计算当前时间到预计超时时间的时间间隔，大于1ms就睡，加上一个随机时间避免多个节点同时选举，导致无法选出leader
			suitableSleepTime = getRandomizedElectionTimeout() + m_lastResetElectionTime - wakeTime;
			m_mtx.unlock();
		}
		
		//把 suitableSleepTime 转成以毫秒为单位的 double 类型数值，然后看看是不是大于 1 毫秒，大于1ms继续睡
		if (std::chrono::duration<double, std::milli>(suitableSleepTime).count() > 1) {
			// 获取当前时间点
			auto start = std::chrono::steady_clock::now();
			//睡眠suitableSleepTime时间
			usleep(std::chrono::duration_cast<std::chrono::microseconds>(suitableSleepTime).count());
			// std::this_thread::sleep_for(suitableSleepTime);
	
			// 获取函数运行结束后的时间点
			auto end = std::chrono::steady_clock::now();
	
			// 计算时间差并输出结果（单位为毫秒）
			std::chrono::duration<double, std::milli> duration = end - start;
	
			// 使用ANSI控制序列将输出颜色修改为紫色
			std::cout << "\033[1;35m electionTimeOutTicker();函数设置睡眠时间为: "
					<< std::chrono::duration_cast<std::chrono::milliseconds>(suitableSleepTime).count() << " 毫秒\033[0m"
					<< std::endl;
			std::cout << "\033[1;35m electionTimeOutTicker();函数实际睡眠时间为: " << duration.count() << " 毫秒\033[0m"
					<< std::endl;
		}
		
		//m_lastResetElectionTime比wakeTime新，代表睡眠期间收到了ae，选举定时器被重置了
		if (std::chrono::duration<double, std::milli>(m_lastResetElectionTime - wakeTime).count() > 0) {
			//说明睡眠的这段时间有重置定时器，那么就没有超时，再次睡眠
			continue;
		}
		doElection();
	}
}

// 批量把 [m_lastApplied + 1, m_commitIndex] 这段未应用的日志取出来，用于传给上层kvserver进行应用
std::vector<ApplyMsg> Raft::getApplyLogs() {
	std::vector<ApplyMsg> applyMsgs;
	myAssert(m_commitIndex <= getLastLogIndex(), format("[func-getApplyLogs-rf{%d}] commitIndex{%d} >getLastLogIndex{%d}",
														m_me, m_commitIndex, getLastLogIndex()));
	// 不断更新应用日志索引，直到其等于commitindex
	while (m_lastApplied < m_commitIndex) {
		m_lastApplied++;
		myAssert(m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].logindex() == m_lastApplied,
				format("rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].LogIndex{%d} != rf.lastApplied{%d} ",
						m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].logindex(), m_lastApplied));
		
		//构造应用日志给上层kvserver，上层kvserver收到command后，进行对应操作，更新kv存储
		ApplyMsg applyMsg;
		applyMsg.CommandValid = true;
		applyMsg.SnapshotValid = false;
		applyMsg.Command = m_logs[getSlicesIndexFromLogIndex(m_lastApplied)].command();
		applyMsg.CommandIndex = m_lastApplied;
		applyMsgs.emplace_back(applyMsg);
		//        DPrintf("[	applyLog func-rf{%v}	] apply Log,logIndex:%v  ，logTerm：{%v},command：{%v}\n",
		//        rf.me, rf.lastApplied, rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].LogTerm,
		//        rf.logs[rf.getSlicesIndexFromLogIndex(rf.lastApplied)].Command)
	}
	return applyMsgs;
}

// 获取新日志(command)应该分配的Index
int Raft::getNewCommandIndex() {
	//	如果len(logs)==0,就为快照的index+1，否则为log最后一个日志+1
	auto lastLogIndex = getLastLogIndex();
	return lastLogIndex + 1;
}

// getPrevLogInfo
// leader调用，传入：服务器index，传出：发送的AE的preLogIndex和PrevLogTerm
void Raft::getPrevLogInfo(int server, int* preIndex, int* preTerm) {
	// logs长度为0返回0,0，不是0就根据nextIndex数组的数值返回
	if (m_nextIndex[server] == m_lastSnapshotIncludeIndex + 1) {
		//要发送的日志是第一个日志，因此直接返回m_lastSnapshotIncludeIndex和m_lastSnapshotIncludeTerm
		*preIndex = m_lastSnapshotIncludeIndex;
		*preTerm = m_lastSnapshotIncludeTerm;
		return;
	}
	auto nextIndex = m_nextIndex[server];
	*preIndex = nextIndex - 1;
	*preTerm = m_logs[getSlicesIndexFromLogIndex(*preIndex)].logterm();	//从log日志中读取preIndex对应的logterm
}

// GetState return currentTerm and whether this server
// believes it is the Leader.
void Raft::GetState(int* term, bool* isLeader) {
	m_mtx.lock();
	DEFER {
		// todo 暂时不清楚会不会导致死锁
		m_mtx.unlock();
	};
  
	// Your code here (2A).
	*term = m_currentTerm;
	*isLeader = (m_status == Leader);
}

// follower接收Leader发过来的快照
/*
	判断快照是否比自己新
	根据快照裁剪或清空自己的日志
	更新本地持久化数据
	把快照应用到上层（比如KV Server）
*/
void Raft::InstallSnapshot1(const raftRpcProctoc::InstallSnapshotRequest *args, raftRpcProctoc::InstallSnapshotResponse *reply) {
	m_mtx.lock();
	DEFER { m_mtx.unlock(); };
	if (args->term() < m_currentTerm) {
		reply->set_term(m_currentTerm);
		//        DPrintf("[func-InstallSnapshot-rf{%v}] leader{%v}.term{%v}<rf{%v}.term{%v} ", rf.me, args.LeaderId,
		//        args.Term, rf.me, rf.currentTerm)

		return;
	}
	if (args->term() > m_currentTerm) {
		//后面两种情况都要接收日志，三变
		m_currentTerm = args->term();
		m_votedFor = -1;
		m_status = Follower;
		persist();
	}
	m_status = Follower;
	m_lastResetElectionTime = now();
	// outdated snapshot，快照index过期拒绝安装
	if (args->lastsnapshotincludeindex() <= m_lastSnapshotIncludeIndex) {
		//        DPrintf("[func-InstallSnapshot-rf{%v}] leader{%v}.LastSnapShotIncludeIndex{%v} <=
		//        rf{%v}.lastSnapshotIncludeIndex{%v} ", rf.me, args.LeaderId, args.LastSnapShotIncludeIndex, rf.me,
		//        rf.lastSnapshotIncludeIndex)
		return;
	}
	//截断日志，修改commitIndex和lastApplied
	//截断日志包括：日志长了，截断一部分，日志短了，全部清空，其实两个是一种情况
	//但是由于现在getSlicesIndexFromLogIndex的实现，不能传入不存在logIndex，否则会panic
	auto lastLogIndex = getLastLogIndex();

	if (lastLogIndex > args->lastsnapshotincludeindex()) {
		// 自己的日志比快照更新，删除快照之前的日志条目
		m_logs.erase(m_logs.begin(), m_logs.begin() + getSlicesIndexFromLogIndex(args->lastsnapshotincludeindex()) + 1);
	} else {
		// 自己的日志比快照旧，清空全部日志
		m_logs.clear();
	}
	m_commitIndex = std::max(m_commitIndex, args->lastsnapshotincludeindex());
	m_lastApplied = std::max(m_lastApplied, args->lastsnapshotincludeindex());
	m_lastSnapshotIncludeIndex = args->lastsnapshotincludeindex();
	m_lastSnapshotIncludeTerm = args->lastsnapshotincludeterm();

	reply->set_term(m_currentTerm);
	// 将接受的快照应用到状态机，异步推送
	ApplyMsg msg;
	msg.SnapshotValid = true;
	msg.Snapshot = args->data();
	msg.SnapshotTerm = args->lastsnapshotincludeterm();
	msg.SnapshotIndex = args->lastsnapshotincludeindex();

	std::thread t(&Raft::pushMsgToKvServer, this, msg);  // 创建新线程并执行b函数，并传递参数
	t.detach();
	//看下这里能不能再优化
	//    DPrintf("[func-InstallSnapshot-rf{%v}] receive snapshot from {%v} ,LastSnapShotIncludeIndex ={%v} ", rf.me,
	//    args.LeaderId, args.LastSnapShotIncludeIndex)
	//持久化
	m_persister->Save(persistData(), args->data());
}

void Raft::pushMsgToKvServer(ApplyMsg msg) { applyChan->Push(msg); }

// 负责查看是否该发送心跳，如果该发起就执行doHearBeat。
void Raft::leaderHearBeatTicker() {
	while (true) {
		//不是leader的话就没有必要进行后续操作，况且还要拿锁，很影响性能，目前是睡眠，后面再优化优化
		while (m_status != Leader) {
			usleep(1000 * HeartBeatTimeout);
			// std::this_thread::sleep_for(std::chrono::milliseconds(HeartBeatTimeout));
		}
		static std::atomic<int32_t> atomicCount = 0;
		
		// 逻辑和选举超时计时器类似，判断是否要发送心跳，还没到时候就睡眠
		std::chrono::duration<signed long int, std::ratio<1, 1000000000>> suitableSleepTime{};
		std::chrono::system_clock::time_point wakeTime{};
		{
			std::lock_guard<std::mutex> lock(m_mtx);
			wakeTime = now();
			suitableSleepTime = std::chrono::milliseconds(HeartBeatTimeout) + m_lastResetHearBeatTime - wakeTime;
		}
		
		// 距离应该发送时间还有1ms就睡眠，并打印睡眠时间
		if (std::chrono::duration<double, std::milli>(suitableSleepTime).count() > 1) {
			std::cout << atomicCount << "\033[1;35m leaderHearBeatTicker();函数设置睡眠时间为: "
					<< std::chrono::duration_cast<std::chrono::milliseconds>(suitableSleepTime).count() << " 毫秒\033[0m"
					<< std::endl;
			// 获取当前时间点
			auto start = std::chrono::steady_clock::now();
	
			usleep(std::chrono::duration_cast<std::chrono::microseconds>(suitableSleepTime).count());
			// std::this_thread::sleep_for(suitableSleepTime);
	
			// 获取函数运行结束后的时间点
			auto end = std::chrono::steady_clock::now();
	
			// 计算时间差并输出结果（单位为毫秒）
			std::chrono::duration<double, std::milli> duration = end - start;
	
			// 使用ANSI控制序列将输出颜色修改为紫色
			std::cout << atomicCount << "\033[1;35m leaderHearBeatTicker();函数实际睡眠时间为: " << duration.count()
					<< " 毫秒\033[0m" << std::endl;
			++atomicCount;
		}
	
		if (std::chrono::duration<double, std::milli>(m_lastResetHearBeatTime - wakeTime).count() > 0) {
			//睡眠的这段时间有重置定时器，没有超时，再次睡眠
			continue;
		}
		// DPrintf("[func-Raft::doHeartBeat()-Leader: {%d}] Leader的心跳定时器触发了\n", m_me);
		doHeartBeat();
	}
}

// leader向follower发送快照
void Raft::leaderSendSnapShot(int server) {
	m_mtx.lock();
	raftRpcProctoc::InstallSnapshotRequest args;
	args.set_leaderid(m_me);
	args.set_term(m_currentTerm);
	args.set_lastsnapshotincludeindex(m_lastSnapshotIncludeIndex);
	args.set_lastsnapshotincludeterm(m_lastSnapshotIncludeTerm);
	args.set_data(m_persister->ReadSnapshot());
  
	raftRpcProctoc::InstallSnapshotResponse reply;
	// 网络rpc是阻塞操作，需要放开锁避免整个系统卡死
	m_mtx.unlock();
	// 向follower发送快照
	bool ok = m_peers[server]->InstallSnapshot(&args, &reply);
	m_mtx.lock();
	DEFER { m_mtx.unlock(); };
	if (!ok) {
	  	return;
	}
	if (m_status != Leader || m_currentTerm != args.term()) {
	  	return;  //中间释放过锁，可能状态已经改变了
	}
	//	无论什么时候都要判断term，发现更高级别的term，需要退位成fowllower
	if (reply.term() > m_currentTerm) {
		//三变+持久化
		m_currentTerm = reply.term();
		m_votedFor = -1;
		m_status = Follower;
		persist();
		m_lastResetElectionTime = now();
		return;
	}
	// 更新follower的日志匹配索引和和leader的下一个发送日志索引
	m_matchIndex[server] = args.lastsnapshotincludeindex();
	m_nextIndex[server] = m_matchIndex[server] + 1;
}

// leader更新commitIndex的核心逻辑
void Raft::leaderUpdateCommitIndex() {
	m_commitIndex = m_lastSnapshotIncludeIndex;
	// for index := rf.commitIndex+1;index < len(rf.log);index++ {
	// for index := rf.getLastIndex();index>=rf.commitIndex+1;index--{
	// 从后往前统计，当前index可以的话之前都可以了
	for (int index = getLastLogIndex(); index >= m_lastSnapshotIncludeIndex + 1; index--) {
		int sum = 0;
		// 统计收到日志的总数
		for (int i = 0; i < m_peers.size(); i++) {
			if (i == m_me) {
				sum += 1;
				continue;
			}
			if (m_matchIndex[i] >= index) {
				sum += 1;
			}
		}
	
		//        !!!只有当前term有新提交的，才会更新commitIndex！！！！
		// log.Printf("lastSSP:%d, index: %d, commitIndex: %d, lastIndex: %d",rf.lastSSPointIndex, index, rf.commitIndex,
		// rf.getLastIndex())
		// 大多数节点有了该日志并且只有当前任期的日志才能被提交
		// 因为前面任期未提交的日志不知道其是否已经同步到大多数节点，数量上可以通过sum确定大多数，但是可能内容是不一样的
		// 例如本地当前term是4，有一个日志是是(ID,term)=7,3，其sum超过半数，但是可能是(7,2)(7,2)，这样会导致id一样，但是term一样，其内容就不一样了
		// 按照上述如果贸然提交，就会导致日志不一致了
		if (sum >= m_peers.size() / 2 + 1 && getLogTermFromLogIndex(index) == m_currentTerm) {
			m_commitIndex = index;
			break;
		}
	}
	//    DPrintf("[func-leaderUpdateCommitIndex()-rf{%v}] Leader %d(term%d) commitIndex
	//    %d",rf.me,rf.me,rf.currentTerm,rf.commitIndex)
}

//进来前要保证logIndex是存在的，即≥rf.lastSnapshotIncludeIndex	，而且小于等于rf.getLastLogIndex()
// 判断本地在logIndex位置上的日志条目的term，是不是等于传进来的 logTerm。
bool Raft::matchLog(int logIndex, int logTerm) {
	myAssert(logIndex >= m_lastSnapshotIncludeIndex && logIndex <= getLastLogIndex(),
			 format("不满足：logIndex{%d}>=rf.lastSnapshotIncludeIndex{%d}&&logIndex{%d}<=rf.getLastLogIndex{%d}",
					logIndex, m_lastSnapshotIncludeIndex, logIndex, getLastLogIndex()));
	return logTerm == getLogTermFromLogIndex(logIndex);
	// if logIndex == rf.lastSnapshotIncludeIndex {
	// 	return logTerm == rf.lastSnapshotIncludeTerm
	// } else {
	// 	return logTerm == rf.logs[rf.getSlicesIndexFromLogIndex(logIndex)].LogTerm
	// }
}

// 持久化
void Raft::persist() {
	// Your code here (2C).
	// 生成需要持久化的data
	auto data = persistData();
	m_persister->SaveRaftState(data);
	// fmt.Printf("RaftNode[%d] persist starts, currentTerm[%d] voteFor[%d] log[%v]\n", rf.me, rf.currentTerm,
	// rf.votedFor, rf.logs) fmt.Printf("%v\n", string(data))
}

// 处理candidate节点的选举请求，判断是否要投票给其他节点
void Raft::RequestVote1(const raftRpcProctoc::RequestVoteArgs* args, raftRpcProctoc::RequestVoteReply* reply) {
	std::lock_guard<std::mutex> lg(m_mtx);
  
	// Your code here (2A, 2B).
	DEFER {
		//应该先持久化，再撤销lock
		persist();
	};
	//对args的term的三种情况分别进行处理，大于小于等于自己的term都是不同的处理
	// reason: 出现网络分区，该竞选者已经OutOfDate(过时）
	if (args->term() < m_currentTerm) {
		reply->set_term(m_currentTerm);
		reply->set_votestate(Expire);
		reply->set_votegranted(false);
		return;
	}
	// fig2:右下角，如果任何时候rpc请求或者响应的term大于自己的term，更新term，并变成follower
	if (args->term() > m_currentTerm) {
		//        DPrintf("[	    func-RequestVote-rf(%v)		] : 变成follower且更新term
		//        因为candidate{%v}的term{%v}> rf{%v}.term{%v}\n ", rf.me, args.CandidateId, args.Term, rf.me,
		//        rf.currentTerm)
		m_status = Follower;
		m_currentTerm = args->term();
		m_votedFor = -1;
	
		//	重置定时器：收到leader的ae，开始选举，透出票
		//这时候更新了term之后，votedFor也要置为-1
	}
	myAssert(args->term() == m_currentTerm,
			 format("[func--rf{%d}] 前面校验过args.Term==rf.currentTerm，这里却不等", m_me));
	//	现在节点任期都是相同的(任期小的也已经更新到新的args的term了)，还需要检查log的term和index是不是匹配的了
  
	int lastLogTerm = getLastLogTerm();
	//只有没投票，且candidate的日志的新的程度 ≥ 接受者的日志新的程度 才会授票
	// 不符合term和index条件
	if (!UpToDate(args->lastlogindex(), args->lastlogterm())) {
		// args.LastLogTerm < lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex < lastLogIndex) {
		//日志太旧了
		if (args->lastlogterm() < lastLogTerm) {
			//                    DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because
			//                    candidate_lastlog_term{%v} < lastlog_term{%v}\n", rf.me, args.CandidateId, args.LastLogTerm,
			//                    lastLogTerm)
		} else {
			//            DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because
			//            candidate_log_index{%v} < log_index{%v}\n", rf.me, args.CandidateId, args.LastLogIndex,
			//            rf.getLastLogIndex())
		}
		reply->set_term(m_currentTerm);
		reply->set_votestate(Voted);
		reply->set_votegranted(false);
	
		return;
	}
	// todo ： 啥时候会出现rf.votedFor == args.CandidateId ，就算candidate选举超时再选举，其term也是不一样的呀
	//     当因为网络质量不好导致的请求丢失重发就有可能！！！！
	// 允许同一个candidate在同一任期内重复拿到同意票（幂等性保证）！
	if (m_votedFor != -1 && m_votedFor != args->candidateid()) {
		//        DPrintf("[	    func-RequestVote-rf(%v)		] : refuse voted rf[%v] ,because has voted\n",
		//        rf.me, args.CandidateId)
		reply->set_term(m_currentTerm);
		reply->set_votestate(Voted);
		reply->set_votegranted(false);
	
		return;
	} else {
		m_votedFor = args->candidateid();
		m_lastResetElectionTime = now();  //认为必须要在投出票的时候才重置定时器，
		//        DPrintf("[	    func-RequestVote-rf(%v)		] : voted rf[%v]\n", rf.me, rf.votedFor)
		reply->set_term(m_currentTerm);
		reply->set_votestate(Normal);
		reply->set_votegranted(true);
	
		return;
	}
}

// term大于自己或者term等于自己且index>=自己
bool Raft::UpToDate(int index, int term) {
	// lastEntry := rf.log[len(rf.log)-1]
  
	int lastIndex = -1;
	int lastTerm = -1;
	getLastLogIndexAndTerm(&lastIndex, &lastTerm);
	return term > lastTerm || (term == lastTerm && index >= lastIndex);
}

// 找到最后一个日志的日志逻辑索引和任期
void Raft::getLastLogIndexAndTerm(int* lastLogIndex, int* lastLogTerm) {
	// 日志为空的话就返回的快照的最后一个索引
	if (m_logs.empty()) {
		*lastLogIndex = m_lastSnapshotIncludeIndex;
		*lastLogTerm = m_lastSnapshotIncludeTerm;
		return;
	} else {
		*lastLogIndex = m_logs[m_logs.size() - 1].logindex();
		*lastLogTerm = m_logs[m_logs.size() - 1].logterm();
		return;
	}
}

/**
 *
 * @return 最新的log的logindex，即log的逻辑index。区别于log在m_logs中的物理index
 * 可见：getLastLogIndexAndTerm()
 */
int Raft::getLastLogIndex() {
	int lastLogIndex = -1;
	int _ = -1;
	getLastLogIndexAndTerm(&lastLogIndex, &_);
	return lastLogIndex;
}

// 获取最后一期日志的term
int Raft::getLastLogTerm() {
	int _ = -1;
	int lastLogTerm = -1;
	getLastLogIndexAndTerm(&_, &lastLogTerm);
	return lastLogTerm;
}

/**
 *
 * @param logIndex log的逻辑index。注意区别于m_logs的物理index
 * @return
 * 根据logindex(日志的逻辑索引)返回对应的日志任期
 */
int Raft::getLogTermFromLogIndex(int logIndex) {
	myAssert(logIndex >= m_lastSnapshotIncludeIndex,
			 format("[func-getSlicesIndexFromLogIndex-rf{%d}]  index{%d} < rf.lastSnapshotIncludeIndex{%d}", m_me,
					logIndex, m_lastSnapshotIncludeIndex));
  
	int lastLogIndex = getLastLogIndex();
  
	myAssert(logIndex <= lastLogIndex, format("[func-getSlicesIndexFromLogIndex-rf{%d}]  logIndex{%d} > lastLogIndex{%d}",
											  m_me, logIndex, lastLogIndex));
  
	if (logIndex == m_lastSnapshotIncludeIndex) {
		return m_lastSnapshotIncludeTerm;
	} else {
	  	return m_logs[getSlicesIndexFromLogIndex(logIndex)].logterm();	// 根据logindex获取对应的物理索引，再访问logterm
	}
}

int Raft::GetRaftStateSize() { return m_persister->RaftStateSize(); }

// 找到index对应的真实下标位置！！！m_logs中的日志
// 限制，输入的logIndex必须保存在当前的logs里面（不包含snapshot）
int Raft::getSlicesIndexFromLogIndex(int logIndex) {
	myAssert(logIndex > m_lastSnapshotIncludeIndex,
			format("[func-getSlicesIndexFromLogIndex-rf{%d}]  index{%d} <= rf.lastSnapshotIncludeIndex{%d}", m_me,
					logIndex, m_lastSnapshotIncludeIndex));
	int lastLogIndex = getLastLogIndex();
	myAssert(logIndex <= lastLogIndex, format("[func-getSlicesIndexFromLogIndex-rf{%d}]  logIndex{%d} > lastLogIndex{%d}",
											  m_me, logIndex, lastLogIndex));
	  /*
		  m_logs 是个数组，它只保存了从 (lastSnapshotIncludeIndex + 1) 开始的日志。
		  想访问 logIndex = X,其真实下标就是X - (lastSnapshotIncludeIndex + 1) = X - lastSnapshotIncludeIndex - 1
	  */
	int SliceIndex = logIndex - m_lastSnapshotIncludeIndex - 1;
	return SliceIndex;
}	

// 发送请求投票rpc
bool Raft::sendRequestVote(int server, std::shared_ptr<raftRpcProctoc::RequestVoteArgs> args,
	std::shared_ptr<raftRpcProctoc::RequestVoteReply> reply, std::shared_ptr<int> votedNum) {
	//这个ok是网络是否正常通信的ok，而不是requestVote rpc是否投票的rpc
	// ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	// todo
	auto start = now();
	DPrintf("[func-sendRequestVote rf{%d}] 向server{%d} 發送 RequestVote 開始", m_me, m_currentTerm, getLastLogIndex());
	bool ok = m_peers[server]->RequestVote(args.get(), reply.get());	//仅代表网络是否通信成功，并不代表对方是否同意投票
	DPrintf("[func-sendRequestVote rf{%d}] 向server{%d} 發送 RequestVote 完畢，耗時:{%d} ms", m_me, m_currentTerm,
	getLastLogIndex(), now() - start);

	if (!ok) {
		// 网络有问题，返回false
		return ok;  //不知道为什么不加这个的话如果服务器宕机会出现问题的，通不过2B  todo
	}
	// for !ok {
	//
	//	//ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	//	//if ok {
	//	//	break
	//	//}
	// } //这里是发送出去了，但是不能保证他一定到达
	//对回应进行处理，要记得无论什么时候收到回复就要检查term
	std::lock_guard<std::mutex> lg(m_mtx);	// 加锁，后续要改变节点的状态
	if (reply->term() > m_currentTerm) {
		m_status = Follower;  //三变：身份，term，和投票
		m_currentTerm = reply->term();
		m_votedFor = -1;
		persist();
		return true;
	} else if (reply->term() < m_currentTerm) {
		return true;
	}
	myAssert(reply->term() == m_currentTerm, format("assert {reply.Term==rf.currentTerm} fail"));

	// todo：这里没有按博客写
	// 没有投票给我，就返回
	if (!reply->votegranted()) {
		return true;
	}

	// 收到的投票数+1
	*votedNum = *votedNum + 1;
	// 成功拿到超过半数的票，选举成功
	if (*votedNum >= m_peers.size() / 2 + 1) {
		//变成leader
		*votedNum = 0;
		if (m_status == Leader) {
			//如果已经是leader了，那么是就是了，不会进行下一步处理了k
			myAssert(false,
			format("[func-sendRequestVote-rf{%d}]  term:{%d} 同一个term当两次领导，error", m_me, m_currentTerm));
		}
		//	第一次变成leader，初始化状态和nextIndex、matchIndex
		m_status = Leader;

		DPrintf("[func-sendRequestVote rf{%d}] elect success  ,current term:{%d} ,lastLogIndex:{%d}\n", m_me, m_currentTerm,
		getLastLogIndex());

		int lastLogIndex = getLastLogIndex();
		for (int i = 0; i < m_nextIndex.size(); i++) {
			// 更新follower的下一个应发日志index和已同步的日志
			m_nextIndex[i] = lastLogIndex + 1;  //有效下标从1开始，因此要+1
			m_matchIndex[i] = 0;                //每换一个领导都是从0开始，见fig2
		}
		std::thread t(&Raft::doHeartBeat, this);  //马上向其他节点宣告自己就是leader
		t.detach();

		persist();
	}
	return true;
}

bool Raft::sendAppendEntries(int server, std::shared_ptr<raftRpcProctoc::AppendEntriesArgs> args,
	std::shared_ptr<raftRpcProctoc::AppendEntriesReply> reply, std::shared_ptr<int> appendNums) {
	//这个ok是网络是否正常通信的ok，而不是requestVote rpc是否投票的rpc
	// 如果网络不通的话肯定是没有返回的，不用一直重试
	// todo： paper中5.3节第一段末尾提到，如果append失败应该不断的retries ,直到这个log成功的被store
	DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc開始 ， args->entries_size():{%d}", m_me,
	server, args->entries_size());
	bool ok = m_peers[server]->AppendEntries(args.get(), reply.get());

	if (!ok) {
	DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc失敗", m_me, server);
		return ok;
	}
	DPrintf("[func-Raft::sendAppendEntries-raft{%d}] leader 向节点{%d}发送AE rpc成功", m_me, server);
	if (reply->appstate() == Disconnected) {
		return ok;
	}
	std::lock_guard<std::mutex> lg1(m_mtx);

	//对reply进行处理
	// 对于rpc通信，无论什么时候都要检查term
	if (reply->term() > m_currentTerm) {
		m_status = Follower;
		m_currentTerm = reply->term();
		m_votedFor = -1;
		return ok;
	} else if (reply->term() < m_currentTerm) {
		DPrintf("[func -sendAppendEntries  rf{%d}]  节点：{%d}的term{%d}<rf{%d}的term{%d}\n", m_me, server, reply->term(),
		m_me, m_currentTerm);
		return ok;
	}

	if (m_status != Leader) {
		//如果不是leader，那么就不要对返回的情况进行处理了
		return ok;
	}
	// term相等

	myAssert(reply->term() == m_currentTerm, format("reply.Term{%d} != rf.currentTerm{%d}   ", reply->term(), m_currentTerm));
	if (!reply->success()) {
		//日志不匹配，正常来说就是index要往前-1，既然能到这里，第一个日志（idnex =
		// 1）发送后肯定是匹配的，因此不用考虑变成负数 因为真正的环境不会知道是服务器宕机还是发生网络分区了
		if (reply->updatenextindex() != -100) {
			// todo:待总结，就算term匹配，失败的时候nextIndex也不是照单全收的，因为如果发生rpc延迟，leader的term可能从不符合term要求
			//变得符合term要求
			//但是不能直接赋值reply.UpdateNextIndex
			DPrintf("[func -sendAppendEntries  rf{%d}]  返回的日志term相等，但是不匹配，回缩nextIndex[%d]：{%d}\n", m_me,
			server, reply->updatenextindex());
			m_nextIndex[server] = reply->updatenextindex();  //失败是不更新mathIndex的
		}
	//	怎么越写越感觉rf.nextIndex数组是冗余的呢，看下论文fig2，其实不是冗余的
	} else {
		*appendNums = *appendNums + 1;
		DPrintf("---------------------------tmp------------------------- 節點{%d}返回true,當前*appendNums{%d}", server, *appendNums);
		// rf.matchIndex[server] = len(args.Entries) //只要返回一个响应就对其matchIndex应该对其做出反应，
		//但是这么修改是有问题的，如果对某个消息发送了多遍（心跳时就会再发送），那么一条消息会导致n次上涨
		m_matchIndex[server] = std::max(m_matchIndex[server], args->prevlogindex() + args->entries_size());
		m_nextIndex[server] = m_matchIndex[server] + 1;
		int lastLogIndex = getLastLogIndex();

		myAssert(m_nextIndex[server] <= lastLogIndex + 1, format("error msg:rf.nextIndex[%d] > lastLogIndex+1, len(rf.logs) = %d   lastLogIndex{%d} = %d", server, m_logs.size(), server, lastLogIndex));
		// 超过半数follower同步
		if (*appendNums >= 1 + m_peers.size() / 2) {
			//可以commit了
			//两种方法保证幂等性，1.赋值为0 	2.上面≥改为==

			*appendNums = 0;
			// todo https://578223592-laughing-halibut-wxvpggvw69qh99q4.github.dev/ 不断遍历来统计rf.commitIndex
			//改了好久！！！！！
			// leader只有在当前term有日志提交的时候才更新commitIndex，因为raft无法保证之前term的Index是否提交
			//只有当前term有日志提交，之前term的log才可以被提交，只有这样才能保证“领导人完备性{当选领导人的节点拥有之前被提交的所有log，当然也可能有一些没有被提交的}”
			// rf.leaderUpdateCommitIndex()
			if (args->entries_size() > 0) {
				DPrintf("args->entries(args->entries_size()-1).logterm(){%d}   m_currentTerm{%d}", args->entries(args->entries_size() - 1).logterm(), m_currentTerm);
			}
			// 只有提交的是本term的日志才能提交
			if (args->entries_size() > 0 && args->entries(args->entries_size() - 1).logterm() == m_currentTerm) {
				DPrintf(
				"---------------------------tmp------------------------- 當前term有log成功提交，更新leader的m_commitIndex "
				"from{%d} to{%d}",
				m_commitIndex, args->prevlogindex() + args->entries_size());
				// 使用max避免
				m_commitIndex = std::max(m_commitIndex, args->prevlogindex() + args->entries_size());
			}
			myAssert(m_commitIndex <= lastLogIndex,
			format("[func-sendAppendEntries,rf{%d}] lastLogIndex:%d  rf.commitIndex:%d\n", m_me, lastLogIndex, m_commitIndex));
			// fmt.Printf("[func-sendAppendEntries,rf{%v}] len(rf.logs):%v  rf.commitIndex:%v\n", rf.me, len(rf.logs),
			// rf.commitIndex)
		}
	}
	return ok;
}

// 重写基类方法,因为rpc远程调用真正调用的是这个方法，调用实现的子函数即可
void Raft::AppendEntries(google::protobuf::RpcController* controller,
	const ::raftRpcProctoc::AppendEntriesArgs* request,
	::raftRpcProctoc::AppendEntriesReply* response, ::google::protobuf::Closure* done) {
	AppendEntries1(request, response);
	done->Run();
}

void Raft::InstallSnapshot(google::protobuf::RpcController* controller,
	const ::raftRpcProctoc::InstallSnapshotRequest* request,
	::raftRpcProctoc::InstallSnapshotResponse* response, ::google::protobuf::Closure* done) {
	InstallSnapshot1(request, response);
	done->Run();
}

void Raft::RequestVote(google::protobuf::RpcController* controller, const ::raftRpcProctoc::RequestVoteArgs* request,
::raftRpcProctoc::RequestVoteReply* response, ::google::protobuf::Closure* done) {
	RequestVote1(request, response);
	done->Run();
}

// 用于接收并处理上层kvserver的操作命令，作为 Leader 角色的节点执行日志追加并同步到其他节点。
void Raft::Start(Op command, int* newLogIndex, int* newLogTerm, bool* isLeader) {
	std::lock_guard<std::mutex> lg1(m_mtx);
	//    m_mtx.lock();
	//    Defer ec1([this]()->void {
	//       m_mtx.unlock();
	//    });
	// 不是leader，不能进行处理，返回
	if (m_status != Leader) {
		DPrintf("[func-Start-rf{%d}]  is not leader");
		*newLogIndex = -1;
		*newLogTerm = -1;
		*isLeader = false;
		return;
	}
  
	raftRpcProctoc::LogEntry newLogEntry;
	newLogEntry.set_command(command.asString());
	newLogEntry.set_logterm(m_currentTerm);
	newLogEntry.set_logindex(getNewCommandIndex());
	m_logs.emplace_back(newLogEntry);
  
	int lastLogIndex = getLastLogIndex();
  
	// leader应该不停的向各个Follower发送AE来维护心跳和保持日志同步，目前的做法是新的命令来了不会直接执行，而是等待leader的心跳触发
	DPrintf("[func-Start-rf{%d}]  lastLogIndex:%d,command:%s\n", m_me, lastLogIndex, &command);
	// rf.timer.Reset(10) //接收到命令后马上给follower发送,改成这样不知为何会出现问题，待修正 todo
	persist();
	*newLogIndex = newLogEntry.logindex();
	*newLogTerm = newLogEntry.logterm();
	*isLeader = true;
}

// 用Boost库进行序列化raft节点状态
std::string Raft::persistData() {
	BoostPersistRaftNode boostPersistRaftNode;
	boostPersistRaftNode.m_currentTerm = m_currentTerm;
	boostPersistRaftNode.m_votedFor = m_votedFor;
	boostPersistRaftNode.m_lastSnapshotIncludeIndex = m_lastSnapshotIncludeIndex;
	boostPersistRaftNode.m_lastSnapshotIncludeTerm = m_lastSnapshotIncludeTerm;
	for (auto& item : m_logs) {
	  boostPersistRaftNode.m_logs.push_back(item.SerializeAsString());
	}
  
	std::stringstream ss;
	boost::archive::text_oarchive oa(ss);
	oa << boostPersistRaftNode;
	return ss.str();
}


// 在 Raft 节点创建时，初始化节点状态，加载持久化数据，并启动必要的后台协程/线程，开始参与选举或领导。在其对应的上层kvserver处调用
void Raft::init(std::vector<std::shared_ptr<RaftRpcUtil>> peers, int me, std::shared_ptr<Persister> persister, std::shared_ptr<LockQueue<ApplyMsg>> applyCh) {
	// 初始化所有节点的RPC通信对象，自己的ID和持久化工具
	m_peers = peers;
	m_persister = persister;
	m_me = me;
	// Your initialization code here (2A, 2B, 2C).
	m_mtx.lock();

	// applier
	this->applyChan = applyCh;	// 初始化和上层状态机的接口，一个自己实现的加锁队列
	//    rf.ApplyMsgQueue = make(chan ApplyMsg)
	// 初始化各种状态
	m_currentTerm = 0;
	m_status = Follower;
	m_commitIndex = 0;
	m_lastApplied = 0;
	m_logs.clear();
	for (int i = 0; i < m_peers.size(); i++) {
		m_matchIndex.push_back(0);
		m_nextIndex.push_back(0);
	}
	m_votedFor = -1;

	m_lastSnapshotIncludeIndex = 0;
	m_lastSnapshotIncludeTerm = 0;
	m_lastResetElectionTime = now();
	m_lastResetHearBeatTime = now();

	// initialize from state persisted before a crash
	readPersist(m_persister->ReadRaftState());
	if (m_lastSnapshotIncludeIndex > 0) {
		m_lastApplied = m_lastSnapshotIncludeIndex;	// 更新应用的索引
		// rf.commitIndex = rf.lastSnapshotIncludeIndex   todo ：崩溃恢复为何不能读取commitIndex
	}

	DPrintf("[Init&ReInit] Sever %d, term %d, lastSnapshotIncludeIndex {%d} , lastSnapshotIncludeTerm {%d}", m_me,
	m_currentTerm, m_lastSnapshotIncludeIndex, m_lastSnapshotIncludeTerm);

	m_mtx.unlock();

	m_ioManager = std::make_unique<monsoon::IOManager>(FIBER_THREAD_NUM, FIBER_USE_CALLER_THREAD);

	// start ticker fiber to start elections
	// 启动三个循环定时器
	// todo:原来是启动了三个线程，现在是直接使用了协程，三个函数中leaderHearBeatTicker
	// 、electionTimeOutTicker执行时间是恒定的，applierTicker时间受到数据库响应延迟和两次apply之间请求数量的影响，这个随着数据量增多可能不太合理，最好其还是启用一个线程。
	m_ioManager->scheduler([this]() -> void { this->leaderHearBeatTicker(); });
	m_ioManager->scheduler([this]() -> void { this->electionTimeOutTicker(); });

	std::thread t3(&Raft::applierTicker, this);
	t3.detach();

	// std::thread t(&Raft::leaderHearBeatTicker, this);
	// t.detach();
	//
	// std::thread t2(&Raft::electionTimeOutTicker, this);
	// t2.detach();
	//
	// std::thread t3(&Raft::applierTicker, this);
	// t3.detach();
}

// 读取持久化数据
void Raft::readPersist(std::string data) {
	if (data.empty()) {
	  return;
	}
	std::stringstream iss(data);
	// 使用boost库进行反序列化
	boost::archive::text_iarchive ia(iss);
	// read class state from archive
	BoostPersistRaftNode boostPersistRaftNode;
	ia >> boostPersistRaftNode;
  
	m_currentTerm = boostPersistRaftNode.m_currentTerm;
	m_votedFor = boostPersistRaftNode.m_votedFor;
	m_lastSnapshotIncludeIndex = boostPersistRaftNode.m_lastSnapshotIncludeIndex;
	m_lastSnapshotIncludeTerm = boostPersistRaftNode.m_lastSnapshotIncludeTerm;
	m_logs.clear();
	for (auto& item : boostPersistRaftNode.m_logs) {
		raftRpcProctoc::LogEntry logEntry;
		logEntry.ParseFromString(item);
		m_logs.emplace_back(logEntry);
	}
}

// 将index及之前的日志生成快照
void Raft::Snapshot(int index, std::string snapshot) {
	std::lock_guard<std::mutex> lg(m_mtx);
	//不能退回去生成旧快照；也不能对还没commit的数据生成快照。
	if (m_lastSnapshotIncludeIndex >= index || index > m_commitIndex) {
	  DPrintf(
		  "[func-Snapshot-rf{%d}] rejects replacing log with snapshotIndex %d as current snapshotIndex %d is larger or "
		  "smaller ",
		  m_me, index, m_lastSnapshotIncludeIndex);
	  return;
	}
	auto lastLogIndex = getLastLogIndex();  //为了检查snapshot前后日志是否一样，防止多截取或者少截取日志
  
	//制造完此快照后剩余的所有日志
	int newLastSnapshotIncludeIndex = index;
	int newLastSnapshotIncludeTerm = m_logs[getSlicesIndexFromLogIndex(index)].logterm();
	std::vector<raftRpcProctoc::LogEntry> trunckedLogs;
	// todo :这种写法有点笨，待改进，而且有内存泄漏的风险
	for (int i = index + 1; i <= getLastLogIndex(); i++) {
	  //注意有=，因为要拿到最后一个日志
	  trunckedLogs.push_back(m_logs[getSlicesIndexFromLogIndex(i)]);
	}
	m_lastSnapshotIncludeIndex = newLastSnapshotIncludeIndex;
	m_lastSnapshotIncludeTerm = newLastSnapshotIncludeTerm;
	m_logs = trunckedLogs;
	m_commitIndex = std::max(m_commitIndex, index);
	m_lastApplied = std::max(m_lastApplied, index);
  
	// rf.lastApplied = index //lastApplied 和 commit应不应该改变呢？？？ 为什么  不应该改变吧
	m_persister->Save(persistData(), snapshot);
  
	DPrintf("[SnapShot]Server %d snapshot snapshot index {%d}, term {%d}, loglen {%d}", m_me, index,
			m_lastSnapshotIncludeTerm, m_logs.size());
	myAssert(m_logs.size() + m_lastSnapshotIncludeIndex == lastLogIndex,
			 format("len(rf.logs){%d} + rf.lastSnapshotIncludeIndex{%d} != lastLogjInde{%d}", m_logs.size(),
					m_lastSnapshotIncludeIndex, lastLogIndex));
}
  