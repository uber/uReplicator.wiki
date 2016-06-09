
# OVERVIEW
Current Mirror Maker design is using the Kafka high level consumer to consume data from multiple regional kafka clusters and produce to aggregation kafka cluster, thus whenever a regional kafka broker is having issue, it will cause rebalancing happens across all the currently serving topics. And this will have undesired consequence: affecting the entire cluster/ existing topics. To be specific, the current problems are as below:

* Problems:
 * Rebalancing (High Level Consumer):
   * happens sporadically -no reason
    * affects the entire cluster, maybe just one topic/partition is having issue (e.g. leader change, gc issue/zookeeper connection died, cannot catch up)
     * takes time to recover, whole cluster will die after 32 retry temps    
      * Bugs - it could happen that one consumer falls off the grid (not owning any partition, but no one else takes care)
      * Metadata problem: might brings down entire cluster (e.g. one topic not exists)
 * Restart required - when new topic gets whitelists

# GOALS
1. Stable MM: Rebalancing only during startup (when a node is added/ deleted)
2. Simple operations: easy to scale up cluster, no server restart for whitelisting topics
3. High throughput: max offset lag is consistently 0.
4. Time SLA (~5min)

*Good to have: auditing capability (might be Chaperone integration)

# ORIGINAL MM DESIGN 
Original Mirror Maker utilizes high level consumer to handle the message reading. It relies on the ZookeeperConsumerConnector to listen to the partition leader change etc. and signal consumer group to rebalance accordingly.

![](https://github.com/uber/umirrormaker/blob/master/wiki/images/Original%20MM%20Design.png)
the gray part is what we want to replace in MM 2.0

In ZookeeperConsumerConnector, it handles consumers interaction with zookeeper, including the rebalancing, leader change, etc.


# PROPOSED DESIGN
## MirrorMaker Controller
MirrorMaker Controller internally wraps itself up with a helix controller and handles all the cluster management workload.

### Helix Controller
[Helix](http://helix.apache.org/) is a generic cluster management framework used for the automatic management of partitioned, replicated and distributed resources hosted on a cluster of nodes. Helix automates reassignment of resources in the face of node failure and recovery, cluster expansion, and reconfiguration.

In this design, we use helix to manage all the nodes in the cluster and also the topic partitions assignment. We define each kafka topic as one helix resource and each kafka topic partition as a helix partition. Helix Controller will register OnlineOffline StateModel and customized balance logic to manage worker nodes and topic partitions assignment. The IdealStates defined in helix is the real topic partition mapping for mirrormaker workers, which will consume from the source kafka stream and produce to destination kafka cluster.

As a cluster manager, Helix controller also exposes REST endpoint to accept request to add/update/delete a topic.

### Terminology corresponding to helix

|Kafka World | Helix World|
|:------------|:------------|
|Kafka Topic | Helix Resource|
|Kafka Topic Partition | Helix Partition|
|Mirrormaker Controller | Helix Controller|
|Mirrormaker Worker | Helix Participant|


## MirrorMaker Worker
MirrorMaker worker registers itself as a helix participant. Worker accepts requests from controller to start/stop consuming for a particular topic partition. 

### Simple Consumer in MirrorMaker Worker
To fully address the rebalancing caused by high level consumer, we decide to go with simple consumer which will support the automatic new topic adding and won’t affect the existing topics when partition leaders changed or new partition added. 

![](https://github.com/uber/umirrormaker/blob/master/wiki/images/Simple%20Consumer%20in%20MirrorMaker%20Worker.png)

## Topic Partition Assignment Management
Controller has the global view of number of mirrormaker workers and the information about topics to be copied.
Controller assigns topic partitions equally across all the available mirrormaker workers.
Controller internally uses helix to store topic partitions assignment in zookeeper.
Topic partitions assignment will be distributed to each mirrormaker worker as state transitions through helix.
For each partition to worker assignment, worker will get an offline to online state transition notification and add the corresponding topic partition to its own simple consumer.
For each partition deleted from assignment, worker will get and online to offline state transition notification and remove this partition from its consumer.
Then the mirrormaker worker will get an offline to online notification and become online to consume data and produce to aggregation cluster then.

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
