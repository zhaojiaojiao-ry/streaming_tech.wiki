# 概念
1. Topologies：一个运行的应用，类似mapreduce中的job，但job是执行完成就结束的，而topology是持续执行的
2. Streams：处理的数据流
3. Tuples：处理的数据流中的每个数据，在spout和bolt、bolt和bolt间传递
4. Spouts：streams的源头；负责从外部数据源读取tuple；将tuple发射到topology中；主要method：open、declareOutputFields、发射nextTuple、ack、fail、close
> 1. open：task初始化的时候调用一次。
> 2. declareOutputFields：定义发射给下游的数据的fields名称。
> 3. nextTuple：负责emit tuple到下游。
> 4. Ack/fail：如果storm发现某个从spout发出的msg在整个stream过程中timeout会调用spout定义的fail方法（重发要自己实现），否则调用ack方法，完成tuple确认。
5. Bolts：topology中负责处理数据的节点；可以选择接受上游节点全部随机tuple，或者接收满足某种规则的tuple，如按某些指定字段对tuple分类；主要method：prepare、execute、ack、cleanup。
> 1. prepare：task初始化的时候调用一次。
> 2. execute：emit tuple到下游。
6. Stream grouping：对于每个bolt，需要定义它接收怎样的stream数据，shuffle随机、fieldgroup按字段分类等
7. Workers
> 1. 一个topology可能运行在一到多台物理机上
> 2. 一台物理机上可以起多个worker，一个worker是一个进程、一个jvm
> 3. 在topology运行中，worker数是可以变化的,setNumWorker
> 4. worker对应物理机的port
8. Executors
> 1. 一个worker内可运行多个executor，一个executor是一个线程
> 2. 一个executor为唯一一个spout或bolt服务
> 3. 一个executor内可运行多个task，多个task就是为唯一一个spout或bolt服务的
> 4. 在topology运行中，一个spout或bolt的executor（线程）数是可以变化的,setSpout, setBolt
9. Tasks
> 1. 一个task执行一个spout或bolt实际的数据处理工作
> 2. 在topology运行中，一个spout或bolt的task数目是固定的, #executors <= #tasks，默认#executor=#task, setNumTasks
# 如何保证可靠性
1. 重发：如果想使用storm的ack重发机制，需要在spout nextTuple加上msgId参数，并在bolt emit时加上tuple参数，这个操作叫做anchor。否则storm不会为这个msg记录ack状态，无法调用spout的ack或fail。当然如果不想保证可靠性，也可以选择unanchor。
2. ack策略实现：如何记录一个msg是否处理完全，使用异或的计算方法。对于spout发出的每个msg，acker task负责记录一个msgid到xor value的映射。从spout发出emit时，记录msgid->xor value=tupleid。在下游每个bolt中通过ack，更新msgid->xor value=老的xor value XOR 收到的tupleid XOR emit到下游的tupleid。这样只有msg经过整条链路之后，xor value才会为0，此时认为msg处理完成。否则如果超时还未完成，就认为失败。
https://blog.csdn.net/dog250/article/details/79673952

# bolt生命周期
https://blog.csdn.net/sanamaz/article/details/51153987

每个spout线程或bolt线程都拥有一个独占的spout或bolt实例。