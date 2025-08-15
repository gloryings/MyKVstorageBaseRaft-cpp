#pragma once
#include <google/protobuf/descriptor.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>
#include <functional>
#include <string>
#include <unordered_map>
#include "google/protobuf/service.h"

class RpcProvider{
public:
	//供外部调用注册服务对象和回调，存储至哈希表中
	void NotifyService(google::protobuf::Service *service);

	//启动rpc服务节点，提供rpc远程服务，开始监听指定端口
	void Run(int nodeIndex, short port);

	//析构函数
	~RpcProvider();

	private:
	//定义事件循环对象和tcpserver
	muduo::net::EventLoop m_eventLoop;
	std::shared_ptr<muduo::net::TcpServer> m_muduo_server;

	// service服务类型信息
	struct ServiceInfo{
		google::protobuf::Service *m_service;	//服务对象
		std::unordered_map<std::string, const google::protobuf::MethodDescriptor *> m_methodMap;	//方法名和其描述符
	};
	//存储注册成功的服务对象名和其对象实例
	std::unordered_map<std::string, ServiceInfo> m_serviceMap;

	// 新的socket连接时触发回调，可用于检测心跳等
	void OnConnection(const muduo::net::TcpConnectionPtr &);
	//已建立连接用户的读写事件回调，用于解析客户端的请求，调用对应的RPC方法
	void OnMessage(const muduo::net::TcpConnectionPtr &, muduo::net::Buffer *, muduo::Timestamp);
	// Closure的回调操作，用于序列化rpc的响应和网络发送
	void SendRpcResponse(const muduo::net::TcpConnectionPtr &, google::protobuf::Message *);
};