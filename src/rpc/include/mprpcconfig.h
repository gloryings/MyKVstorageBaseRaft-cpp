#pragma once

#include <string>
#include <unordered_map>

// rpcserverip   rpcserverport    zookeeperip   zookeeperport
/*
rpcserverip=127.0.0.1
rpcserverport=8080
zookeeperip=192.168.1.1
zookeeperport=2181
*/
// 框架读取配置文件类
class MprpcConfig {
 public:
  // 负责解析加载配置文件，并存入m_configMap中
  void LoadConfigFile(const char *config_file);
  // 查询配置项信息，即查询m_configMap中key对应的value值
  std::string Load(const std::string &key);

 private:
  std::unordered_map<std::string, std::string> m_configMap;
  // 去掉字符串前后的空格
  void Trim(std::string &src_buf);
};