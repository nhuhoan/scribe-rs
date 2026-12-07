// Independent reader from Apache Thrift's C++ TFileTransport implementation.
#include <thrift/transport/TFileTransport.h>
#include <iostream>
#include <memory>
#include <string>
int main(int argc,char**argv) {
  if(argc!=4) return 2;
  auto file=std::make_shared<apache::thrift::transport::TFileTransport>(argv[1],true);
  file->setChunkSize(static_cast<uint32_t>(std::stoul(argv[2])));
  const size_t expected=std::stoul(argv[3]);
  uint8_t buffer[4096]; size_t total=0;
  try {
    while(total<expected) {
      const auto count=file->read(buffer,static_cast<uint32_t>(std::min(sizeof(buffer),expected-total)));
      if(count==0) return 3;
      std::cout.write(reinterpret_cast<char*>(buffer),count);total+=count;
    }
  } catch(const std::exception& e) {std::cerr<<e.what()<<std::endl;return 4;}
  return 0;
}
