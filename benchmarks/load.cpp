// Scribe Log load generator: one thread per connection, closed loop, unique sequence per record.
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
using Clock=std::chrono::steady_clock;
static void i32(std::string&s,uint32_t v){v=htonl(v);s.append((char*)&v,4);}
static void str(std::string&s,const std::string&v){i32(s,v.size());s+=v;}
struct Res{std::vector<float> lat;long acked=0,rejected=0;long last=0;bool broken=false;};
static bool rd(int f,char*b,size_t n){while(n){ssize_t r=read(f,b,n);if(r<=0)return false;b+=r;n-=r;}return true;}
static bool wr(int f,const char*b,size_t n){while(n){ssize_t r=send(f,b,n,MSG_NOSIGNAL);if(r<=0)return false;b+=r;n-=r;}return true;}
static void run(int port,int id,int batch,int size,Clock::time_point end,Res&out){
  int f=socket(AF_INET,SOCK_STREAM,0),one=1;setsockopt(f,IPPROTO_TCP,TCP_NODELAY,&one,4);
  sockaddr_in a{};a.sin_family=AF_INET;a.sin_port=htons(port);a.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
  if(connect(f,(sockaddr*)&a,sizeof a)){out.broken=true;return;}
  std::string b;i32(b,0);i32(b,0x80010001);str(b,"Log");i32(b,1);b+=std::string("\x0f\0\x01\x0c",4);i32(b,batch);
  std::vector<size_t> at;
  for(int i=0;i<batch;i++){b+=std::string("\x0b\0\x01",3);str(b,"bench");b+=std::string("\x0b\0\x02",3);i32(b,size);at.push_back(b.size());b+=std::string(size,'x');b+='\0';}
  b+='\0';uint32_t n=htonl(b.size()-4);memcpy(&b[0],&n,4);
  long seq=0;std::vector<char> r(4096);
  while(Clock::now()<end){
    for(int i=0;i<batch;i++){char t[24];snprintf(t,sizeof t,"%03d-%012ld-",id,seq+i+1);memcpy(&b[at[i]],t,17);}
    auto s=Clock::now();uint32_t len;
    if(!wr(f,b.data(),b.size())||!rd(f,(char*)&len,4)||(len=ntohl(len))>r.size()||!rd(f,r.data(),len)){out.broken=true;break;}
    uint32_t code;memcpy(&code,&r[len-5],4);
    if(code==0){out.lat.push_back(std::chrono::duration<float,std::milli>(Clock::now()-s).count());out.acked+=batch;seq+=batch;out.last=seq;}
    else{out.rejected++;usleep(1000);} // TRY_LATER: resend the same records after 1 ms.
  }
  close(f);
}
int main(int c,char**v){
  int port=atoi(v[1]),conns=atoi(v[2]),batch=atoi(v[3]),size=atoi(v[4]);double secs=atof(v[5]);
  std::vector<Res> res(conns);std::vector<std::thread> t;auto s=Clock::now();auto end=s+std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(secs));
  for(int i=0;i<conns;i++)t.emplace_back(run,port,i,batch,size,end,std::ref(res[i]));for(auto&x:t)x.join();
  double el=std::chrono::duration<double>(Clock::now()-s).count();std::vector<float> l;long a=0,r=0;int broken=0;std::string last;
  for(auto&x:res){l.insert(l.end(),x.lat.begin(),x.lat.end());a+=x.acked;r+=x.rejected;broken+=x.broken;last+=(last.empty()?"":",")+std::to_string(x.last);}
  std::sort(l.begin(),l.end());auto q=[&](double p){return l.empty()?0.f:l[std::min(l.size()-1,(size_t)(l.size()*p))];};
  printf("{\"acked\":%ld,\"rejected\":%ld,\"secs\":%.4f,\"p50\":%.4f,\"p99\":%.4f,\"broken\":%d,\"last\":[%s]}\n",a,r,el,q(.5),q(.99),broken,last.c_str());
}
