<!-- 
1.编写proto文件，定义客户端和服务端的序列化和反序列化、mesage格式等，此处需要两个文件，分别对应client-kvserver kvserver-raftleader
2.生成代码 → 客户端和服务器都需要用相同的 rpc.proto 文件生成对应的 C++/Java/Python 代码。
3.编译后，客户端和服务器将会有相同的 Request 和 Response 类定义。
4.kvserver->raft集群的访问通常如下所示：
	在大多数 Raft 实现中，客户端的典型行为是：
	首次请求发送给任意节点
	如果命中 Follower，Follower 返回当前 Leader 信息（包括 Leader 地址）
	客户端接收重定向，更新 Leader 地址，并向新的 Leader 发送请求
综上，raftRpcPro包含了rpc通信过程中的protobuf的定义和实现，需要编写raftRPC.proto和kvServerRPC.proto
 -->