# 概念
1. Topologies：一个运行的应用，类似mapreduce中的job，但job是执行完成就结束的，而topology是持续执行的
2. Streams：处理的数据流
3. Tuples：处理的数据流中的每个数据，在spout和bolt、bolt和bolt间传递
4. Spouts：streams的源头；负责从外部数据源读取tuple；将tuple发射到topology中；主要method：open、declareOutputFields、发射nextTuple、ack、fail
> 1. open：
declareOutputFields：定义发射给下游的数据的fields名称。
> 2. nextTuple：负责发射tuple到下游。
> 3. Ack/fail：如果storm发现某个从spout发出的msg在整个stream过程中timeout会调用spout定义的fail方法，否则调用ack方法，完成tuple确认
5. Bolts：topology中负责处理数据的节点；可以选择接受上游节点全部随机tuple，或者接收满足某种规则的tuple，如按某些指定字段对tuple分类；主要method：execute、ack
> 1. execute：发射tuple到下游
	5.	Stream grouping
	a.	对于每个bolt，需要定义它接收怎样的stream数据
	i.	shuffle随机、fileds按字段分类等
	6.	Workers
	a.	一个topology可能运行在一到多台物理机上
	b.	一台物理机上可以起多个worker，一个worker是一个进程、一个jvm
	c.	在topology运行中，worker数是可以变化的
	d.	setNumWorker
	e.	worker对应物理机的port
	7.	Executors
	a.	一个worker内可运行多个executor，一个executor是一个线程
	b.	一个executor为唯一一个spout或bolt服务
	c.	一个executor内可运行多个task，多个task就是为唯一一个spout或bolt服务的
	d.	在topology运行中，一个spout或bolt的executor（线程）数是可以变化的
	e.	setSpout, setBolt
	8.	Tasks
	a.	一个task执行一个spout或bolt实际的数据处理工作
	b.	在topology运行中，一个spout或bolt的task数目是固定的
	c.	#executors <= #tasks，默认#executor=#task
	d.	setNumTasks
	9.	如何保证可靠性
	a.	tuple在spout、bolt的传输过程中，可以被anchor，比如在bolt中emit新tuple时，以老tuple作为第一个参数，这样一个tuple的spout root tuple就会持续被记录下来，当一个tuple处理失败时可以调用spout的fail方法来实现重发等策略。老tuple也可能不止一个，而是一组。
	b.	当然，如果对可靠性没有要求，也可以选择unanchor
	c.	ack策略：如何记录一个msg是否处理完全，使用异或的计算方法。对于每个msg，记录一个xor value。在每个spout/bolt中，xor value=xor value XOR 处理的上游tupleid XOR emit的下游tupleid。这样只有msg经过整条链路之后，xor value才会为0，此时认为msg处理完成。
nimbus
supervisor
zookeeper