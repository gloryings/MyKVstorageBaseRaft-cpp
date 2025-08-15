//
// Created by swx on 24-1-5.
//

#ifndef SKIPLIST_H
#define SKIPLIST_H
/* ************************************************************************
> File Name:     skiplist.h
> Author:        ljh刘军辉
> Description:
 ************************************************************************/

#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>

#define STORE_FILE "store/dumpFile"		//序列化保存跳表的文件路径

static std::string delimiter = ":";
// Class template to implement node，K,V分别代表键的类型和值的类型
template <typename K, typename V>
class Node {
 	public:
		Node() {}
		Node(K k, V v, int);
		~Node();
		K get_key() const;
		V get_value() const;
		void set_value(V);
		// Linear array to hold pointers to next node of different level
		/*
		Node<K, V> **forward;   ==	std::vector<Node<K,V>*> forward;这样写可以节省空间
		Node<K, V> 是一个 类模板的实例化类型，例如Node<std::string, int> 
		例如：
		Level 3:  A ---------> B -----------> E
		Level 2:  A ----> C -> B ----> D ---> E
		Level 1:  A -> G -> C -> B -> H -> D -> E

		A.forward[0] -> 表示第1层指向下一个节点->G
		A.forward[1] -> 表示第2层指向下一个节点->C
		A.forward[2] -> 表示第3层指向下一个节点->B
		*/
		Node<K, V> **forward;
		int node_level;

	private:
		K key;
		V value;
};

template <typename K, typename V>
Node<K, V>::Node(const K k, const V v, int level) {
  this->key = k;
  this->value = v;
  this->node_level = level;

  // level + 1, because array index is from 0 - level
  // forward[i]表示在第i层这个节点所指向的同层下一个节点
  this->forward = new Node<K, V> *[level + 1];

  // Fill forward array with 0(NULL)
  memset(this->forward, 0, sizeof(Node<K, V> *) * (level + 1));
};

template <typename K, typename V>
Node<K, V>::~Node() {
  delete[] forward;
};

template <typename K, typename V>
K Node<K, V>::get_key() const {
  return key;
};

template <typename K, typename V>
V Node<K, V>::get_value() const {
  return value;
};

template <typename K, typename V>
void Node<K, V>::set_value(V value) {
  this->value = value;
};

// Class template to implement node
/*
这个类的目的是为跳表节点提供一个“快照”容器，方便进行序列化保存。
它将节点的键和值分别存到两个 vector 中，然后用 Boost Serialization 库实现持久化（保存到文件、从文件加载等）。
*/
template <typename K, typename V>
class SkipListDump {
	public:
		// 声明友元函数，方便用boost库进行序列化保存
		friend class boost::serialization::access;

		//序列化模板，用于告诉Boost库哪些成员变量需要被序列化，在保存和加载时会调用
		template <class Archive>
		void serialize(Archive &ar, const unsigned int version) {
			ar &keyDumpVt_;
			ar &valDumpVt_;
		}
		std::vector<K> keyDumpVt_;
		std::vector<V> valDumpVt_;

	public:
		// 将一个node存入keyDumpVt_和valDumpVt_中，用于持久化
		void insert(const Node<K, V> &node);
};

template <typename K, typename V>
class SkipList {
	public:
		SkipList(int);
		~SkipList();
		int get_random_level();		// 生成一个节点的随机层级
		Node<K, V> *create_node(K, V, int);		// 创建一个新的跳表节点
		int insert_element(K, V);
		void display_list();	// 打印跳表当前结构。
		bool search_element(K, V &value);
		void delete_element(K);
		void insert_set_element(K &, V &);	//插入元素，存在则改变其值
		std::string dump_file();	//序列化后保存文件，实现持久化
		void load_file(const std::string &dumpStr);	//读取文件，反序列化并插入跳表
		//递归删除节点
		void clear(Node<K, V> *);
		int size();

	private:
		// 将dump出来的key=value的字符串分开
		void get_key_value_from_string(const std::string &str, std::string *key, std::string *value);
		bool is_valid_string(const std::string &str);	//判断字符串是否合法

		private:
		// Maximum level of the skip list
		int _max_level;

		// current level of skip list
		int _skip_list_level;

		// pointer to header node
		Node<K, V> *_header;

		// file operator
		std::ofstream _file_writer;
		std::ifstream _file_reader;

		// skiplist current element count
		int _element_count;

		std::mutex _mtx;  // mutex for critical section
};


// Insert given key and value in skip list
// return 1 means element exists
// return 0 means insert successfully
/*
                           +------------+
                           |  insert 50 |
                           +------------+
level 4     +-->1+                                                      100
                 |
                 |                      insert +----+
level 3         1+-------->10+---------------> | 50 |          70       100
                                               |    |
                                               |    |
level 2         1          10         30       | 50 |          70       100
                                               |    |
                                               |    |
level 1         1    4     10         30       | 50 |          70       100
                                               |    |
                                               |    |
level 0         1    4   9 10         30   40  | 50 |  60      70       100
                                               +----+

*/
template <typename K, typename V>
int SkipList<K, V>::insert_element(const K key, const V value) {
	_mtx.lock();	//加锁，防止插入冲突
	Node<K, V> *current = this->_header;

	// create update array and initialize it
	// update is array which put node that the node->forward[i] should be operated later
	// upadate[i]用来记录每一层上，插入点前的节点，后续需要更新和使用
	Node<K, V> *update[_max_level + 1];
	memset(update, 0, sizeof(Node<K, V> *) * (_max_level + 1));

	// start form highest level of skip list
	for (int i = _skip_list_level; i >= 0; i--) {
		while (current->forward[i] != NULL && current->forward[i]->get_key() < key) {
			current = current->forward[i];
		}
		// update指向每层插入位置左边的节点，即最后一个大于key的节点
		update[i] = current;
	}

	// reached level 0 and forward pointer to right node, which is desired to insert key.
	// 来到第1层的插入位置右节点
	current = current->forward[0];

	// if current node have key equal to searched key, we get it
	// 已存在
	if (current != NULL && current->get_key() == key) {
		std::cout << "key: " << key << ", exists" << std::endl;
		_mtx.unlock();
		return 1;
	}

	// if current is NULL that means we have reached to end of the level
	// if current's key is not equal to key that means we have to insert node between update[0] and current node
	// 不存在该key的节点
	if (current == NULL || current->get_key() != key) {
		// Generate a random level for node
		int random_level = get_random_level();

		// If random level is greater thar skip list's current level, initialize update value with pointer to header
		/*
		如果新节点的层数超过当前跳表最大层数，
		那就更新 update[] 数组的高层部分为 _header，并更新跳表层数。
		*/
		if (random_level > _skip_list_level) {
			for (int i = _skip_list_level + 1; i < random_level + 1; i++) {
				update[i] = _header;
			}
			_skip_list_level = random_level;
		}

		// create new node with random level generated
		Node<K, V> *inserted_node = create_node(key, value, random_level);

		// insert node，在每层链表中插入节点，在update[i]和update[i].forword[i]之间
		for (int i = 0; i <= random_level; i++) {
			inserted_node->forward[i] = update[i]->forward[i];
			update[i]->forward[i] = inserted_node;
		}
		std::cout << "Successfully inserted key:" << key << ", value:" << value << std::endl;
		_element_count++;
	}
	_mtx.unlock();
	return 0;
}

// Display skip list
template <typename K, typename V>
void SkipList<K, V>::display_list() {
	std::cout << "\n*****Skip List*****" << "\n";
	// 逐层打印
	for (int i = 0; i <= _skip_list_level; i++) {
		Node<K, V> *node = this->_header->forward[i];
		std::cout << "Level " << i << ": ";
		while (node != NULL) {
			std::cout << node->get_key() << ":" << node->get_value() << ";";
			node = node->forward[i];
		}
		std::cout << std::endl;
	}
}

// todo 对dump 和 load 后面可能要考虑加锁的问题
/*
使用 读写锁
对dump用读锁(share)
对Load用写锁(unique)
*/
// Dump data in memory to file
template <typename K, typename V>
std::string SkipList<K, V>::dump_file() {
	// std::cout << "dump_file-----------------" << std::endl;
	//
	//
	// _file_writer.open(STORE_FILE);
	// 只需要压缩第0层，包含所有key value
	Node<K, V> *node = this->_header->forward[0];
	SkipListtDump<K, V> dumper;
	while (node != nullptr) {
		dumper.insert(*node);
		// _file_writer << node->get_key() << ":" << node->get_value() << "\n";
		// std::cout << node->get_key() << ":" << node->get_value() << ";\n";
		node = node->forward[0];
	}
	std::stringstream ss;
	boost::archive::text_oarchive oa(ss);
	oa << dumper;
	return ss.str();
	// _file_writer.flush();
	// _file_writer.close();
}

// Load data from disk
template <typename K, typename V>
void SkipList<K, V>::load_file(const std::string &dumpStr) {
	// _file_reader.open(STORE_FILE);
	// std::cout << "load_file-----------------" << std::endl;
	// std::string line;
	// std::string* key = new std::string();
	// std::string* value = new std::string();
	// while (getline(_file_reader, line)) {
	//     get_key_value_from_string(line, key, value);
	//     if (key->empty() || value->empty()) {
	//         continue;
	//     }
	//     // Define key as int type
	//     insert_element(stoi(*key), *value);
	//     std::cout << "key:" << *key << "value:" << *value << std::endl;
	// }
	// delete key;
	// delete value;
	// _file_reader.close();

	if (dumpStr.empty()) {
		return;
	}
	// 反序列化，反序列化后 dumper.keyDumpVt_ 和 dumper.valDumpVt_ 里就填满了之前序列化的键值数据。
	SkipListDump<K, V> dumper;
	std::stringstream iss(dumpStr);
	boost::archive::text_iarchive ia(iss);
	ia >> dumper;
	for (int i = 0; i < dumper.keyDumpVt_.size(); ++i) {
		insert_element(dumper.keyDumpVt_[i], dumper.valDumpVt_[i]);
	}
}

// Get current SkipList size
template <typename K, typename V>
int SkipList<K, V>::size() {
  	return _element_count;
}

// 从一个字符串中提取出 key 和 value
template <typename K, typename V>
void SkipList<K, V>::get_key_value_from_string(const std::string &str, std::string *key, std::string *value) {
	if (!is_valid_string(str)) {
		return;
	}
	*key = str.substr(0, str.find(delimiter));
	*value = str.substr(str.find(delimiter) + 1, str.length());
}

// 判断字符串合法性
template <typename K, typename V>
bool SkipList<K, V>::is_valid_string(const std::string &str) {
	if (str.empty()) {
		return false;
	}
	if (str.find(delimiter) == std::string::npos) {
		return false;
	}
	return true;
}

// Delete element from skip list
template <typename K, typename V>
void SkipList<K, V>::delete_element(K key) {
	_mtx.lock();
	Node<K, V> *current = this->_header;
	Node<K, V> *update[_max_level + 1];
	memset(update, 0, sizeof(Node<K, V> *) * (_max_level + 1));

	// 从最高层一路查找往下，找出目标key在每一层前面的节点，记录在update数组中
	for (int i = _skip_list_level; i >= 0; i--) {
		while (current->forward[i] != NULL && current->forward[i]->get_key() < key) {
			current = current->forward[i];
		}
		update[i] = current;
	}

	current = current->forward[0];
	if (current != NULL && current->get_key() == key) {
		// start for lowest level and delete the current node of each level
		for (int i = 0; i <= _skip_list_level; i++) {
			// if at level i, next node is not target node, break the loop.
			// 说明更高的层也没有等于current的节点了
			if (update[i]->forward[i] != current) break;

			update[i]->forward[i] = current->forward[i];
		}

		// Remove levels which have no elements
		// 删除空层
		while (_skip_list_level > 0 && _header->forward[_skip_list_level] == 0) {
		_skip_list_level--;
		}

		std::cout << "Successfully deleted key " << key << std::endl;
		delete current;
		_element_count--;
	}
	_mtx.unlock();
	return;
}

/**
 * \brief 作用与insert_element相同类似，
 * insert_element是插入新元素，
 * insert_set_element是插入元素，如果元素存在则改变其值
 */
template <typename K, typename V>
void SkipList<K, V>::insert_set_element(K &key, V &value) {
  V oldValue;
  if (search_element(key, oldValue)) {
    delete_element(key);
  }
  insert_element(key, value);
}

// Search for element in skip list
/*
                           +------------+
                           |  select 60 |
                           +------------+
level 4     +-->1+                                                      100
                 |
                 |
level 3         1+-------->10+------------------>50+           70       100
                                                   |
                                                   |
level 2         1          10         30         50|           70       100
                                                   |
                                                   |
level 1         1    4     10         30         50|           70       100
                                                   |
                                                   |
level 0         1    4   9 10         30   40    50+-->60      70       100

查找的过程是“从上到下、从左到右”：
for each level from top to bottom:
    while 当前节点的 forward[i] 不为空 且 forward[i].key < key:
        向右移动
current 就停在“level 0 中小于等于 key 的最后一个节点”。
*/
template <typename K, typename V>
bool SkipList<K, V>::search_element(K key, V &value) {
	std::cout << "search_element-----------------" << std::endl;
	Node<K, V> *current = _header;

	// start from highest level of skip list
	// current 就停在“level 0 中小于等于 key 的最后一个节点”, 即key节点左边一个节点
	for (int i = _skip_list_level; i >= 0; i--) {
		while (current->forward[i] && current->forward[i]->get_key() < key) {
		current = current->forward[i];
		}
	}

	// reached level 0 and advance pointer to right node, which we search
	current = current->forward[0];	// 向右走一步，看是否是目标key

	// if current node have key equal to searched key, we get it
	if (current and current->get_key() == key) {
		value = current->get_value();
		std::cout << "Found key: " << key << ", value: " << current->get_value() << std::endl;
		return true;
	}

	std::cout << "Not Found Key:" << key << std::endl;
	return false;
}

template <typename K, typename V>
void SkipListDump<K, V>::insert(const Node<K, V> &node) {
	keyDumpVt_.emplace_back(node.get_key());
	valDumpVt_.emplace_back(node.get_value());
}

// construct skip list
template <typename K, typename V>
SkipList<K, V>::SkipList(int max_level) {
	this->_max_level = max_level;
	this->_skip_list_level = 0;
	this->_element_count = 0;

	// create header node and initialize key and value to null
	K k;
	V v;
	this->_header = new Node<K, V>(k, v, _max_level);	// 创建哨兵节点
};

template <typename K, typename V>
SkipList<K, V>::~SkipList() {
	if (_file_writer.is_open()) {
		_file_writer.close();
	}
	if (_file_reader.is_open()) {
		_file_reader.close();
	}

	//递归删除跳表链条
	if (_header->forward[0] != nullptr) {
		clear(_header->forward[0]);
	}
	delete (_header);
}

// 清空
template <typename K, typename V>
void SkipList<K, V>::clear(Node<K, V> *cur) {
	if (cur->forward[0] != nullptr) {
		clear(cur->forward[0]);	//删除第0层的后续节点，因为第0层包含了所有节点
	}
	delete (cur);
}

// 获取随机一层节点
template <typename K, typename V>
int SkipList<K, V>::get_random_level() {
	int k = 1;
	//每层的节点期望是前一层的一半
	while (rand() % 2) {
		k++;
	}
	k = (k < _max_level) ? k : _max_level;
	return k;
};
#endif  // SKIPLIST_H