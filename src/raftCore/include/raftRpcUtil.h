//
// Created by ljh on 25-2-24.
//

#ifndef RAFTRPC_H
#define RAFTRPC_H

#include "raftRPC.pb.h"

/// @brief 维护当前节点对其他某一个结点的所有rpc发送通信的功能
// 对于一个raft节点来说，对于任意其他的节点都要维护一个rpc连接，即MprpcChannel
// 让每个节点可以向其他任意节点发起 RPC 请求，实现 AppendEntries、RequestVote、InstallSnapshot 的远程调用。

class RaftRpcUtil{
	private:
		raftRpcProctoc::raftRpc_Stub *stub_;		//指向protobuf自动生成的RPC Stub类的指针
	public:
	//主动调用其他节点的三个方法,可以按照mit6824来调用，但是别的节点调用自己的好像就不行了，要继承protoc提供的service类才行
	bool AppendEntries(raftRpcProctoc::AppendEntriesArgs *args, raftRpcProctoc::AppendEntriesReply *response);
	bool InstallSnapshot(raftRpcProctoc::InstallSnapshotRequest *args, raftRpcProctoc::InstallSnapshotResponse *response);
	bool RequestVote(raftRpcProctoc::RequestVoteArgs *args, raftRpcProctoc::RequestVoteReply *response);
	//响应其他节点的方法
	/**
	 *
	 * @param ip  远端ip
	 * @param port  远端端口
	 */
  RaftRpcUtil(std::string ip, short port);
  ~RaftRpcUtil();
};


#endif  // RAFTRPC_H