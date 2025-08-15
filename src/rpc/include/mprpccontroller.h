#pragma once
#include <google/protobuf/service.h>
#include <string>
/*
用于控制RPC过程，提供错误处理，状态管理等功能
主要功能：
	检查调用是否失败
	记录错误信息
	支持取消 RPC 调用
*/
class MprpcController : public google::protobuf::RpcController {
 public:
  MprpcController();
  void Reset();
  bool Failed() const;
  std::string ErrorText() const;
  void SetFailed(const std::string& reason);

  // 目前未实现具体的功能
  void StartCancel();	//请求取消RPC调用
  bool IsCanceled() const;	//检查是否已取消
  void NotifyOnCancel(google::protobuf::Closure* callback);		//当调用被取消时，执行callback回调。

 private:
  bool m_failed;          // RPC方法执行过程中的状态
  std::string m_errText;  // RPC方法执行过程中的错误信息
};