
#include "Persister.h"
#include "util.h"

// todo:会涉及反复打开文件的操作，没有考虑如果文件出现问题会怎么办？？
void Persister::Save(const std::string raftstate, const std::string snapshot) {
	std::lock_guard<std::mutex> lg(m_mtx);
	clearRaftStateAndSnapshot();	//清除已有的raft状态和快照
	// 将raftstate和snapshot写入本地文件
	m_raftStateOutStream << raftstate;
	m_snapshotOutStream << snapshot;
}

std::string Persister::ReadSnapshot() {
	std::lock_guard<std::mutex> lg(m_mtx);
	// 如果文件流已打开，则关闭它。避免多个线程同时读取和写入一个文件，后续使用defer语句保证在函数结束时重新打开
	if (m_snapshotOutStream.is_open()) {
		m_snapshotOutStream.close();
	}

	//使用defer语句保证函数执行完用追加模式打开文件流
	DEFER {
		m_snapshotOutStream.open(m_snapshotFileName);  //默认是追加
	};
	// 打开快照文件用于读取
	std::fstream ifs(m_snapshotFileName, std::ios_base::in);
	if (!ifs.good()) {
		return "";
	}
	// 读取文件内容
	std::string snapshot;
	ifs >> snapshot;
		ifs.close();
	return snapshot;
}

// 存储raft状态
void Persister::SaveRaftState(const std::string &data) {
	std::lock_guard<std::mutex> lg(m_mtx);
	// 将raftstate和snapshot写入本地文件
	clearRaftState();
	m_raftStateOutStream << data;	//追加写
	m_raftStateSize += data.size();	//长度累加
}

// 获取当前m_raftStateSize
long long Persister::RaftStateSize() {
	std::lock_guard<std::mutex> lg(m_mtx);

	return m_raftStateSize;
}

std::string Persister::ReadRaftState() {
	std::lock_guard<std::mutex> lg(m_mtx);

	std::fstream ifs(m_raftStateFileName, std::ios_base::in);
	if (!ifs.good()) {
		return "";
	}
	std::string snapshot;
	ifs >> snapshot;
	ifs.close();
	return snapshot;
}

Persister::Persister(const int me)
    : m_raftStateFileName("raftstatePersist" + std::to_string(me) + ".txt"),
      m_snapshotFileName("snapshotPersist" + std::to_string(me) + ".txt"),
      m_raftStateSize(0) {
	/**
	 * 检查文件状态并清空文件
	 */
	bool fileOpenFlag = true;
	std::fstream file(m_raftStateFileName, std::ios::out | std::ios::trunc);	//用写入并清空的方式打开这个文件
	if (file.is_open()) {
		file.close();	//关闭，后续用于绑定
	} else {
		fileOpenFlag = false;
	}
	file = std::fstream(m_snapshotFileName, std::ios::out | std::ios::trunc);
	if (file.is_open()) {
		file.close();
	} else {
		fileOpenFlag = false;
	}
	if (!fileOpenFlag) {
		DPrintf("[func-Persister::Persister] file open error");
	}
	/**
	 * 绑定流
	 */
	m_raftStateOutStream.open(m_raftStateFileName);
	m_snapshotOutStream.open(m_snapshotFileName);
}

Persister::~Persister() {
	if (m_raftStateOutStream.is_open()) {
		m_raftStateOutStream.close();
	}
	if (m_snapshotOutStream.is_open()) {
		m_snapshotOutStream.close();
	}
}

// 清空 Raft 状态内容并重置大小。
void Persister::clearRaftState() {
	m_raftStateSize = 0;
	// 关闭文件流
	if (m_raftStateOutStream.is_open()) {
		m_raftStateOutStream.close();
	}
	// 重新打开文件流并清空文件内容
	m_raftStateOutStream.open(m_raftStateFileName, std::ios::out | std::ios::trunc);
}

// 清空 Snapshot 状态内容并重置大小。
void Persister::clearSnapshot() {
	if (m_snapshotOutStream.is_open()) {
		m_snapshotOutStream.close();
	}
	m_snapshotOutStream.open(m_snapshotFileName, std::ios::out | std::ios::trunc);
}

void Persister::clearRaftStateAndSnapshot() {
	clearRaftState();
	clearSnapshot();
}
