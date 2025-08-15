# MyKVstorageBaseRaft-cpp

一个使用 **C++** 实现的基于 **Raft 一致性算法** 的分布式键值存储系统。  
支持节点间一致性复制、日志持久化、故障恢复，适用于分布式系统中的数据一致性场景。

## 特性
- **Raft 协议实现**
  - 领导者选举
  - 日志复制
  - 安全提交
- **键值存储**
  - 基本的 `GET` / `PUT` / `DELETE` 操作
- **持久化**
  - 日志文件存储，节点重启可恢复
- **多节点集群**
  - 支持多个节点运行并保持一致性

## 架构
[ Client ] → [ Leader Node ] → [ Follower Node 1 ]
→ [ Follower Node 2 ]


## 环境要求
- C++11 或以上
- CMake 3.15+
- Protobuf（用于 RPC 通信）
- g++ / clang++

## 构建与运行
```bash
# 克隆仓库
git clone git@github.com:gloryings/MyKVstorageBaseRaft-cpp.git
cd MyKVstorageBaseRaft-cpp

# 创建构建目录并编译
mkdir build && cd build
cmake ..
make -j$(nproc)

# 运行（示例）
./raft_node --id 1 --config ../config/node1.conf
