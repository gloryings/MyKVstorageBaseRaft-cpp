#pragma once

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#include <boost/archive/text_iarchive.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/serialization/access.hpp>
#include <condition_variable>  // pthread_condition_t
#include <functional>
#include <iostream>
#include <mutex>  // pthread_mutex_t
#include <queue>
#include <random>
#include <sstream>
#include <thread>
#include "config.h"

/*
	类似Go语言的defer语句，作用域退出时自动执行某个回调，它主要用于：
	1.作用域退出时清理资源
	2.确保即使发生异常，资源也会正确释放
	3.简化代码

	创建 DeferClass 对象时，把一段待执行的函数保存起来。
	这个 DeferClass 对象 一旦析构，就执行保存的函数。
	所以只要在作用域里临时声明一个 DeferClass，
	不管正常return、还是异常抛出，只要出了作用域，析构一定触发，


*/
template <class F>
class DeferClass {
	public:
		// 移动构造函数，用同类型的右值引用（临时对象）初始化新对象，可以使用DeferClass a=std::move(b)
		// 通常得配合std::forward<F>使用，可以保持f的左值/右值属性，直接m_func(f)是不可以的，因为f是一个右值，会报错
		// 左值是具名对象，可以取地址、出现在=左边，右值是临时对象，没有地址，只能出现在=右边

		/*
		解释下std::move
			template<typename T>
			typename std::remove_reference<T>::type&& move(T&& t) noexcept {
				return static_cast<typename std::remove_reference<T>::type&&>(t);
			}
		翻译成人话就是：
		std::move(x)就是把x强制转换成右值引用（T&&）。
		它不会移动任何东西，它只是做了一个类型转换！
		因此 Foo c = std::move(a);  // 移动构造，因为std::move(a)是右值
		std::move不移动，只是把左值"伪装成"右值！
		*/
		DeferClass(F&& f) : m_func(std::forward<F>(f)) {}
		// 普通带参数构造函数，接收F类型的参数，通常是function，接收左值引用
		DeferClass(const F& f) : m_func(f) {}
		~DeferClass() { m_func(); }

		// 禁用类拷贝构造函数和拷贝赋值运算符，避免一个m_func被多个diferclass管理，违反了资源管理一致性
		DeferClass(const DeferClass& e) = delete;				//显式DeferClass obj1(obj2)	隐式，拷贝初始化DeferClass obj1=obj2
		DeferClass& operator=(const DeferClass& e) = delete;	// obj1=obj2

	private:
		F m_func;
};

#define _CONCAT(a, b) a##b		//将a和b组合成一个新的标识符
/*
创建了一个landa表达式
_MAKE_DEFER_(42); => DeferClass defer_placeholder42 = [&]();
*/
#define _MAKE_DEFER_(line) DeferClass _CONCAT(defer_placeholder, line) = [&]()

#undef DEFER
/*
DEFER { cout << "First defer" << endl; };   =>   DeferClass defer_placeholder12 = [&]() { cout << "First defer" << endl; };
其中line是一个预定义宏，在编译期间被替换为代码所在的行号，保证生成一个唯一变量名
*/
#define DEFER _MAKE_DEFER_(__LINE__)

// 日志打印
void DPrintf(const char* format, ...);

void myAssert(bool condition, std::string message = "Assertion failed!");

// 字符串格式化
/*
示例：
std::string msg = format("Hello, %s! You are %d years old.", "Alice", 25);
std::cout << msg;  // 输出: Hello, Alice! You are 25 years old.
*/
template <typename... Args>
std::string format(const char* format_str, Args... args) {
    int size_s = std::snprintf(nullptr, 0, format_str, args...) + 1; // "\0"
    if (size_s <= 0) { throw std::runtime_error("Error during formatting."); }
    auto size = static_cast<size_t>(size_s);
    std::vector<char> buf(size);
    std::snprintf(buf.data(), size, format_str, args...);
    return std::string(buf.data(), buf.data() + size - 1);  // remove '\0'
}

//时间获取
std::chrono::_V2::system_clock::time_point now();			// 当前时间
std::chrono::milliseconds getRandomizedElectionTimeout();	// 随机选举超时时间
void sleepNMilliseconds(int N);								// 线程睡眠nms


// ////////////////////////异步写日志的日志队列
// read is blocking!!! LIKE  go chan
/*
主要用途是多生产者-单消费者模型中，多个线程可以向队列中写入日志，而一个线程从队列中读取日志并写入文件
在使用时其实只是存储一个command，用于raft节点和对应的kvserver之间通信
*/
template <typename T>
class LockQueue {
 	public:
	// 多个worker线程都会写日志queue
	void Push(const T& data) {
		std::lock_guard<std::mutex> lock(m_mutex);	//使用lock_guard，在退出作用域时会自动释放锁，即便是出现异常，解决了申请锁但是没有释放的问题
		m_queue.push(data);
		m_condvariable.notify_one();	//唤醒读取日志线程

	}

  	// 一个线程读日志queue，写日志文件
	T Pop() {
		std::unique_lock<std::mutex> lock(m_mutex);	//这里用unique_lock是因为lock_guard不支持解锁，而unique_lock支持，配合日志队列为空，使用m_condvariable使用
		/*
		Pop线程执行 -> 发现队列空 -> 调用 wait(lock)
			|
			|-----> (1) unlock mutex
			|-----> (2) 线程休眠 (等待 notify)
			|
		<被Push线程叫醒>
			|
			|-----> (3) 自动 lock mutex
			|
		继续执行，取数据
		m_condvariable.wait(lock)释放mutex，让生产者使用，然后让pop线程休眠，等待生产者notify后自动唤醒并加mutex
		好处：
			如果不解锁，Push线程就永远拿不到锁，Push不了数据，就永远唤不醒Pop线程，死锁了。
			如果休眠时不释放CPU资源，线程会一直挂在CPU上，浪费大量资源。
			唤醒后要重新加锁，不然多线程环境下取数据不安全。
		*/
		while (m_queue.empty()) {
			// 日志队列为空，使用m_condvariable.wait(lock)自动释放锁并阻塞，直到被唤醒
			m_condvariable.wait(lock);
		}
		T data = m_queue.front();
		m_queue.pop();
		return data;
	}

	/*
		超时读取数据，避免因为没有数据而等待过久
	*/
	bool timeOutPop(int timeout, T* ResData)  // 添加一个超时时间参数，默认为 50 毫秒
	{
		std::unique_lock<std::mutex> lock(m_mutex);

		// 获取当前时间点，并计算出超时时刻
		auto now = std::chrono::system_clock::now();
		auto timeout_time = now + std::chrono::milliseconds(timeout);

		// 在超时之前，不断检查队列是否为空
		while (m_queue.empty()) {
			// 解锁lock，并休眠直到被notify唤醒或者timeout_time超时时间到达，如果被timeout_time超时时间到达唤醒，就返回false
			if (m_condvariable.wait_until(lock, timeout_time) == std::cv_status::timeout) {
				// 如果已经超时了，就返回一个空对象，避免调用线程长时间阻塞
				return false;
			} 
			else {
				continue;
			}
		}

		T data = m_queue.front();
		m_queue.pop();
		*ResData = data;
		return true;
	}

	private:
	std::queue<T> m_queue;
	std::mutex m_mutex;		//信号量，可以用std::unique_lock或者lock_guard的方法进行申请和释放
	std::condition_variable m_condvariable;		// 条件变量，让一个线程等待某个条件满足后再继续执行，避免忙等，通常配合std::mutex
};
// 两个对锁的管理用到了RAII的思想，防止中途出现问题而导致资源无法释放的问题！！！
// std::lock_guard 和 std::unique_lock 都是 C++11 中用来管理互斥锁的工具类，它们都封装了 RAII（Resource Acquisition Is
// Initialization）技术，使得互斥锁在需要时自动加锁，在不需要时自动解锁，从而避免了很多手动加锁和解锁的繁琐操作。
// std::lock_guard 是一个模板类，它的模板参数是一个互斥量类型。当创建一个 std::lock_guard
// 对象时，它会自动地对传入的互斥量进行加锁操作，并在该对象被销毁时对互斥量进行自动解锁操作。std::lock_guard
// 不能手动释放锁，因为其所提供的锁的生命周期与其绑定对象的生命周期一致。 std::unique_lock
// 也是一个模板类，同样的，其模板参数也是互斥量类型。不同的是，std::unique_lock 提供了更灵活的锁管理功能。可以通过
// lock()、unlock()、try_lock() 等方法手动控制锁的状态。当然，std::unique_lock 也支持 RAII
// 技术，即在对象被销毁时会自动解锁。另外， std::unique_lock 还支持超时等待和可中断等待的操作。

// 封装Raft传递的Key-Value存储命令，用于一致性维护
/*
	存储 操作类型（Get/Put/Append）、Key、Value 以及 客户端 ID 和请求序列号。
	通过 Boost 序列化 将 Op 转换为 字符串格式，便于 Raft 传输。
	解析字符串，恢复为 Op 对象。
	重载 operator<<，支持 std::cout 直接打印 Op 对象。
*/
class Op{
	public:
		// Your definitions here.
		// Field names must start with capital letters,
		// otherwise RPC will break.
		std::string Operation;  // "Get" "Put" "Append"
		std::string Key;
		std::string Value;
		std::string ClientId;  //客户端号码
		int RequestId;         //客户端号码请求的Request的序列号，为了保证线性一致性
							// IfDuplicate bool // Duplicate command can't be applied twice , but only for PUT and APPEND
 	public:
		// todo
		//为了协调raftRPC中的command只设置成了string,这个的限制就是正常字符中不能包含|
		//当然后期可以换成更高级的序列化方法，比如protobuf
		std::string asString() const {
			std::stringstream ss;		//存储序列化数据
			boost::archive::text_oarchive oa(ss);	//创建Boost文本序列化对象
			// write class instance to archive
			oa << *this;
			// close archive
			return ss.str();
		}

		bool parseFromString(std::string str){
			std::stringstream iss(str);
			boost::archive::text_iarchive ia(iss);
			ia >> *this;
			return true;
		}
	
	public:
		// 支持 std::cout << Op 打印 Op 信息，方便调试。
		// 友元函数不是类的成员函数，但是可以访问类的私有变量
		friend std::ostream& operator<<(std::ostream& os, const Op& obj) {
		  os << "[MyClass:Operation{" + obj.Operation + "},Key{" + obj.Key + "},Value{" + obj.Value + "},ClientId{" +
					obj.ClientId + "},RequestId{" + std::to_string(obj.RequestId) + "}";  // 在这里实现自定义的输出格式
		  return os;
		}
	private:
		friend class boost::serialization::access;	//允许Boost访问Op的私有变量
		// Boost序列化
		template <class Archive>
		void serialize(Archive& ar, const unsigned int version) {
			ar& Operation;
			ar& Key;
			ar& Value;
			ar& ClientId;
			ar& RequestId;
		}

};

///////////////////////////////////////////////kvserver reply err to clerk

const std::string OK = "OK";
const std::string ErrNoKey = "ErrNoKey";
const std::string ErrWrongLeader = "ErrWrongLeader";

////////////////////////////////////获取可用端口

bool isReleasePort(unsigned short usPort);	//检查指定端口是否可用

bool getReleasePort(short& port);			//获取可用端口

// int main(int argc, char** argv)
//{
//     short port = 9060;
//     if(getReleasePort(port)) //在port的基础上获取一个可用的port
//     {
//         std::cout << "可用的端口号为：" << port << std::endl;
//     }
//     else
//     {
//         std::cout << "获取可用端口号失败！" << std::endl;
//     }
//     return 0;
// }