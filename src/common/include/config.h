#pragma once

const bool Debug = true;

const int debugMul = 1;		//  时间单位的倍率因子，主要用于适配不同网络环境的 RPC 速度。
const int HeartBeatTimeout = 25 * debugMul;		//心跳超时机制，一般比minRandomizedElectionTime选举超时小一个数量级
const int ApplyInterval = 10 * debugMul;		//leader日志提交的时间间隔

//选举超时时间，随机，避免多个节点同时发起选举导致选票分裂，从而一直无法选出leader
const int minRandomizedElectionTime = 300 * debugMul;  // ms
const int maxRandomizedElectionTime = 500 * debugMul;  // ms

const int CONSENSUS_TIMEOUT = 500 * debugMul;  // ms	一定时间内未能达成共识，需要重新发起选举或者重新同步日志

// 协程相关设置

const int FIBER_THREAD_NUM = 1;              // 协程库中线程池大小
const bool FIBER_USE_CALLER_THREAD = false;  // 是否使用caller_thread执行调度任务
