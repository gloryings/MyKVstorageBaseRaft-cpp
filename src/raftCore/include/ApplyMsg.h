#ifndef APPLYMSG_H
#define APPLYMSG_H
#include <string>
/*
	这是 Raft 和上层应用（KVServer 等）通信的唯一出口。
	当日志达成一致并提交后，Leader 会通过这个 channel 发送 ApplyMsg，告知上层状态机：
	“这条日志可以应用了”
	或 “我恢复了某个快照”
	只服务层使用它；Raft 本身不会消费它。
	在实验中（lab2B）这个 queue 是必须的，用来将日志 Apply 到状态机。
*/
class ApplyMsg
{
	public:
	/*
	收到日志（CommandValid=true）
		→ 直接把日志里的 command 执行到 map 里。
	收到快照（SnapshotValid=true），
		→ 停止 apply 日志，直接拿 snapshot 反序列化，恢复整个 map。
	*/
		bool CommandValid;		// 这个消息是否包含一个有效的命令。
		std::string Command;	// 命令内容，一条条记录下来的操作指令（增删改查）
		int CommandIndex;		// 命令在Raft日志中的索引
		bool SnapshotValid;		// 表示这个消息是否包含一个有效的快照
		std::string Snapshot;	// 快照内容，把执行了日志后的最终状态打包保存
		int SnapshotTerm;		// 快照所处任期
		int SnapshotIndex;		// 快照对应的日志索引
	  
	public:
	// 两个valid最开始要赋予false！！
	ApplyMsg()
		: CommandValid(false),
			Command(),
			CommandIndex(-1),
			SnapshotValid(false),
			SnapshotTerm(-1),
			SnapshotIndex(-1){
			};
};

#endif  // APPLYMSG_H