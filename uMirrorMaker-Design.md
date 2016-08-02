# Background
The current Kafka MirrorMaker design uses the Kafka high-level consumer to consume data from multiple regional Kafka clusters and produce to an aggregation Kafka cluster. This means that whenever a regional Kafka broker has an issue, it causes rebalancing across all the currently serving topics. Some undesired consequences come along with that, affecting the entire cluster and existing topics. To be specific, the current problems are below:

* Problems:
 * Rebalancing (High-level consumer):
    * Happens sporadically for no reason
    * Affects the entire cluster even when just one topic/partition undergoes an issue (e.g., leader change, gc issue/zookeeper connection died, cannot catch up)
     * Takes time to recover, and whole cluster will die after 32 retry temps    
     * Bugs - it could happen that one consumer falls off the grid (not owning any partition, but no one else takes care)
     * Metadata problem: might brings down entire cluster (e.g. one topic not exists)
 * Restart required when new topic gets whitelists

# Kafka MirrorMaker's Design
The original MirrorMaker tool shipped with Kafka (as of 0.8.2) uses the high-level consumer to handle message reading. It relies on the ZookeeperConsumerConnector to listen to the partition for issues like leader change, etc., and signal consumer group to rebalance accordingly.

![](https://github.com/uber/umirrormaker/blob/master/wiki/images/Original%20MM%20Design.png)
The gray part is what we want to replace with uMirrorMaker.

ZookeeperConsumerConnector handles consumers' interaction with Zookeeper, including rebalancing, leader change, etc.

# Goals of uMirrorMaker
1. Stable mirroring: Rebalancing only during startup (when a node is added/ deleted)
2. Simple operations: Easy to scale up cluster, no server restart for whitelisting topics
3. High throughput: Max offset lag is consistently 0
4. Time SLA: ~5min

*Good to have: Auditing capability (might be Chaperone integration)


# Proposed uMirrorMaker Design
## uMirrorMaker Controller
The uMirrorMaker controller internally wraps itself up with a Helix controller and handles all the cluster management workload.

### Helix Controller
[Helix](http://helix.apache.org/) is a generic cluster management framework used for the automatic management of partitioned, replicated, and distributed resources hosted on a cluster of nodes. Helix automates reassignment of resources in the face of node failure and recovery, cluster expansion, and reconfiguration.

In this design, we use Helix to manage all the nodes in the cluster and assign topic partitions. We define each Kafka topic as one Helix resource and each Kafka topic partition as a Helix partition. Helix controller registers OnlineOffline StateModel and customized balance logic to manage worker nodes and topic partitions assignment. The IdealStates defined in Helix is the real topic partition mapping for uMirrorMaker workers, which consumes from the source Kafka stream and produces to the destination Kafka cluster.

As a cluster manager, Helix controller also exposes REST endpoints to accept requests to add/update/delete a topic.

### Helix Terminology Map

|Kafka World | Helix World|
|:------------|:------------|
|Kafka Topic | Helix Resource|
|Kafka Topic Partition | Helix Partition|
|Mirrormaker Controller | Helix Controller|
|Mirrormaker Worker | Helix Participant|


## uMirrorMaker Worker
A uMirrorMaker worker registers itself as a Helix participant. The worker accepts requests from the controller to start/stop consuming for a particular topic partition. 

### Simple Consumer in uMirrorMaker Worker
To fully address the rebalancing caused by the high-level consumer, we use Simple Consumer. It supports the automatic new topic adding and won’t affect the existing topics when partition leaders change or a new partition gets added. 

![](https://github.com/uber/umirrormaker/blob/master/wiki/images/Simple%20Consumer%20in%20MirrorMaker%20Worker.png)

## Topic Partition Assignment Management
The controller has the global view of number of uMirrorMaker workers and the information about topics to be copied.
Controller assigns topic partitions equally across all the available uMirrorMaker workers.
Internally, it uses Helix to store topic partitions' assignment in Zookeeper.
The assignment of topic partitions is distributed to each uMirrorMaker worker as state transitions through Helix.
For each partition to worker assignment, the worker gets an offline to online state transition notification and adds the corresponding topic partition to its own simple consumer.
For each partition deleted from the assignment, the worker gets an online to offline state transition notification and removes this partition from its consumer.
Then the uMirrorMaker worker gets an offline to online notification and goes online to consume data and produce to aggregation cluster.

### Common Cluster Behavior
**Add new topic**

When adding a new topic to controller, the controller will assign each partition to the worker currently serving minimum number of partitions.
Note: if enabled auto topic whitelisting, controller will auto whitelist topics in both source and destination kafka clusters.

**Delete existing topic**

When deleting an existing topic from controller, controller will just remove this topic from idealStates. Then corresponding mirrormaker workers will get online to offline transition message and drop those topic partitions.

**Expand partitions for existing topic**

When expanding a topic in controller, similar to adding new topic, controller assigns expanded partitions use the same mechanism as adding new topic.
Note: if enabled auto topic whitelisting, topic expansion in mirrormaker will happen automatically.

**Add/Remove new mirrormaker worker**

Mirrormaker controller register a listener on live mirrormaker instance change. So whenever there is mirrormaker workers added/removed, this listener will be notified and schedule a rebalance job with a configurable delay(default is 2 minutes). After 2 minutes, the rebalance job kicks off and checks the current cluster status to see if rebalance should happen or not. By adding fixed delay here, controller won't do rebalance when there is zookeeper disconnection/reconnection issue or rolling restarting mirrormaker workers. So rebalancing only happens when there is actual machine added or failure scenario.

### Cluster Expansion/Shrinking
Usually in production, we deploy 3 controllers, 1 of them is the leader. All the mirrormaker workers will join the cluster as helix participants and wait for the topic partitions assignment.
Whenever new mirrormaker workers added or existed mirrormaker workers got removed, controller will detect this and rebalance the cluster accordingly.

### Cluster status monitoring/validation.
Controller will periodically check current idealStates and externalView to make sure they are aligned and report mismatching topics and partitions to metrics.
Controller has option to create Kafka observer, which will periodically fetch topics information from Kafka. In this case, controller will also compare topic info from Kafka brokers with controller assignment. If the number of partitions assigned is different from what broker has, controller will report mismatch topics and partitions metrics.
