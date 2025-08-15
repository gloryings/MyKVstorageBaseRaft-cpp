
/// @brief 维护当前节点对其他某一个结点的所有rpc发送通信的功能
// 对于一个raft节点来说，对于任意其他的节点都要维护一个rpc连接，即MprpcChannel
// 让每个节点可以向其他任意节点发起 RPC 请求，实现 AppendEntries、RequestVote、InstallSnapshot 的远程调用。

/*
类型				谁发起		谁接收			用途说明
AppendEntries		Leader		Follower	心跳 & 日志复制
InstallSnapshot		Leader		Follower	Follower 落后太多时发送快照
RequestVote			 Candidate	所有其他节点	发起选举
// Client (stub) -> Channel -> Server (service) -> Channel -> Client (stub)，
raft集群内部通信中的客户端通常是leader和candidate（使用stub）， service通常是follower(server接受并返回结果)
*/

#include "raftRpcUtil.h"

#include <mprpcchannel.h>
#include <mprpccontroller.h>	// 用于管理rpc调用状态（成功或失败，错误信息等）

bool RaftRpcUtil::AppendEntries(raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *response) {
	MprpcController controller;		
	stub_->AppendEntries(&controller, args, response, nullptr);	//通过stub_对象调用远程方法，stub_通过一个channel封装了远程调用，并返回结果
	//调用channel_->CallMethod(descriptor()->method(0),controller, request, response, done);
	// channel是MprpcChannel，继承public google::protobuf::RpcChannel
	// 内部会执行 channel->CallMethod(...)
	/*
	 → raftRpc_Stub::AppendEntries(...)
     → channel->CallMethod(...)   ← MprpcChannel 就是这个 channel
         → MprpcChannel::CallMethod(...)  // 你自己实现的核心逻辑
	*/
	return !controller.Failed();
}

bool RaftRpcUtil::InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest *args,
                                  raftRpcProctoc::InstallSnapshotResponse *response) {
	MprpcController controller;
	stub_->InstallSnapshot(&controller, args, response, nullptr);
	return !controller.Failed();
}

bool RaftRpcUtil::RequestVote(raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *response) {
	MprpcController controller;
	stub_->RequestVote(&controller, args, response, nullptr);
	return !controller.Failed();
}

//先开启服务器，再尝试连接其他的节点，中间给一个间隔时间，等待其他的rpc服务器节点启动

RaftRpcUtil::RaftRpcUtil(std::string ip, short port) {
	//*********************************************  */
	//发送rpc设置
  	stub_ = new raftRpcProctoc::raftRpc_Stub(new MprpcChannel(ip, port, true));
}

RaftRpcUtil::~RaftRpcUtil() { delete stub_; }
