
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
5. Dynamic whitelisting: don’t need to restart the Mirror Maker when adding a new topic

*Good to have: auditing capability (might be Chaperone integration)

# ORIGINAL MM DESIGN 
Original Mirror Maker utilizes high level consumer to handle the message reading. It relies on the ZookeeperConsumerConnector to listen to the partition leader change etc. and signal consumer group to rebalance accordingly.

![](https://lh3.googleusercontent.com/LYMuVGj4LPADWGalczWYEsV2E8S3jM97ZWEaywQd07J51UUYJTbRw4p8ha80uwaJG61umevLqXQf_LDq8I-V-Fb2NoFYkEYlb-ZYD8N6jwfu7p5jRMsjbLjdyx6CT8NU8m55gVHcuyFNfvvo7XYfzKfGEWD7NUOrksePXP6UBtw2v1RiJNM-ZUTdlFn-8UCVpKFxRu5A5CU3MgJP4O0ct9O2xtKZdUFpnGMzm3Q8dVriHBCxIZSs_wNGNtcfbsZCF6ZOQuDvkIPgY0L2R05fJ0PAd29_jWs5ndUP1v_6OOB_CyaOva7PyrIlPUo0LedM__v10De1HePsA9qfXmuCkMatPsXMOq1-f6WWKhmkBoaAbvFMq30NKP-p-0t7GO0FZjBHnny-aNKMm_d12sn2Kx6ALzs4sxGrOuhHKhqmnZsVIOTkB0NqKuocbnyORExD-BqbJQGRHZUFwAjhcFhteDcOE6IR4C5u1AhIfgjM2pKdGnxD08PBY7iqQkICfUIWVPZMmf0mvpEKq2kJdgIBmYCsxSXdjWDxgD5dzGV9TeZquPBiQd-X4DjXloSsqRLASlPYO8T-S8KW16BXSYbI_18uM7tLww=w2200-h1136-no)
-> the gray part is what we want to replace in MM 2.0 <-

In ZookeeperConsumerConnector, it handles consumers interaction with zookeeper, including the rebalancing, leader change, etc.


# PROPOSED DESIGN
## Helix Controller
[Helix](http://helix.apache.org/) is a generic cluster management framework used for the automatic management of partitioned, replicated and distributed resources hosted on a cluster of nodes. Helix automates reassignment of resources in the face of node failure and recovery, cluster expansion, and reconfiguration.
In our case, we define each topic as a helix resource and each topic partition as a helix partition. For controller, we register OnlineOffline StateModel and customized balance logic. For IdealStates, we need to specify the topic partition to a MM worker, which will consume the stream and produce to destination kafka cluster.
For helix participant, which is Mirror Maker workers in our case, will take care of getting call from helix to start/stop consume topic/partition. Helix controller will listen to external request to add or delete a topic and send that request to corresponding worker.

## Simple Consumer in Mirror Maker 
To fully address the rebalancing caused by high level consumer, we decide to go with simple consumer which will support the automatic new topic adding and won’t affect the existing topics when partition leaders changed or new partition added. 

![](https://lh3.googleusercontent.com/50JWMoQHqItRGCq2UxOOZp80y4r3SfbH-IIBZ-0pLx27z5fx9d5t25RBr5vgAE2Ax6Vc29bs163rASh-1ivMCRnod2Tn_9_AZTrcpdu-wuSIQxbHH9ZksvmvVHIdgBWvyu2ToILHLE9eJ4wJ4vVCgfw_DJpcyeSawhLFoSkNaZeBeZE7M26HUyyg7QKmxYzaZZk5GMpkj-f5bLrsvrVpiju6mMh29beSg4a_T06a9ppTP62ExccuXk_OLxrMl0Ol3d_cvdfdgEeTvHWarph7lVzVRsr1dk3KWwadfPc0gCeyEb0K00Zddx-6Kuj8SCHyHmYGnM1A6sVuNAgk_vZSl9c1WJ-GLbjl2jzaYnAjWMhLjQ5oO_Y9ygiBm1t84JKeFHm_27aVsJHMdlW8DAsxo1Vwryuy_DAJdClgOdO9oW5DvNGbFrjajmEf_4gXL-qNYHnkibd6SbVBAaAYgkdmP_opQ4tueAPyj5IX3DQyzkm14vPOUAWHTycVBVSjQhIesO1tDnDG3Q5OJ-xtvEx7b8FwBVfxeJeRrTcKck8RVG0luo_CS6QwkCKHdHM9EoKxlqwBAYEPtahusEx-tY-LHvsoeqi6tg=w2016-h1178-no)


### Terminology corresponding to helix

|Kafka World | Helix World|
|:------------|:------------|
|Kafka Topic | Helix Resource|
|Kafka Topic Partition | Helix Partition|
|Mirrormaker Controller | Helix Controller|
|Mirrormaker Worker | Helix Participant|


### Topic partition assignment
Controller has the global view of number of mirrormaker workers and the information about topics to be copied.
Controller assigns topic partitions equally across all the available mirrormaker workers.
Controller internally uses helix to store topic partitions assignment in zookeeper.
Topic partitions assignment will be distributed to each mirrormaker worker as state transitions through helix.
For each partition to worker assignment, worker will get an offline to online state transition notification and add the corresponding topic partition to its own simple consumer.
For each partition deleted from assignment, worker will get and online to offline state transition notification and remove this partition from its consumer.
Then the mirrormaker worker will get an offline to online notification and become online to consume data and produce to aggregation cluster then.

### Cluster Management
**Add new topic**

When adding a new topic to controller, the controller will assign each partition to the worker currently serving minimum number of partitions.
Note: if enabled auto topic whitelisting, controller will auto whitelist topics in both source and destination kafka clusters.

**Delete existing topic**

When deleting an existing topic from controller, controller will just remove this topic from idealStates. Then corresponding mirrormaker workers will get online to offline transition message and drop those topic partitions.

**Expand partitions for existing topic**

When expanding a topic in controller, similar to adding new topic, controller assigns expanded partitions use the same mechanism as adding new topic.
Note: if enabled auto topic whitelisting, topic expansion in mirrormaker will happen automatically.

**Add/Remove new mirrormaker worker**

Mirrormaker controller register a listener on live mirrormaker instance change. So whenever there is mirrormaker workers added/removed, this listener will wake up and schedule a rebalance job with a configurable delay(usually 2 minutes). After 2 minutes, the rebalance job kicks off and checks the current cluster status to see if we really need to do rebalance here. By adding fixed delay here, controller won't do rebalance when there is zookeeper disconnection/reconnection issue or rolling restarting mirrormaker workers. So rebalancing only happens when there is actual machine added or failure scenario.

### Cluster Changes
Usually in production, we deploy 3 controllers, 1 of them is the leader. All the mirrormaker workers will join the cluster helix participants and wait for the topic partitions assignment.
Whenever new mirrormaker workers added or old mirrormaker workers removed, controller will detect this and rebalance the cluster accordingly.

### Cluster status monitoring/validation.
Controller will periodically check current idealStates and externalView to make sure they are aligned and report mismatching topics and partitions to metrics.
Controller has option to create Kafka observer, which will periodically fetch topics information from Kafka. In this case, controller will also compare topic info from Kafka brokers with controller assignment. If the number of partitions assigned is different from what broker has, controller will report mismatch topics and partitions metrics.


## Mirrormaker 2.0
As mentioned above, the main issue in old MirrorMaker is because of the high-level consumer, which has the rebalancing issue. And in MirrorMaker 2.0, it delegates the topic-partition assignment to Helix controller, so each MirrorMaker worker just needs to listen to the Helix controller requests after it registers itself as a Helix participant to Helix manager.


# Chaperone integration
### Introduction (what is Chaperone)

Chaperone is the Kafka Audit System built in Uber. The high level design follows [C-1], but is adjusted to address the particular scalability and accuracy challenges rising from Uber’s global scale. This system provides message flow and lag monitoring for all the topics in our kafka pipeline from end to end. Given the extensive visibility, we can locate issue very quickly and quantify the impact on data quality if necessary.

There are two types of components in the audit system, i.e. AuditLibrary and AuditService. The former one is embedded into other systems to audit messages; while, the latter one is standalone process that keeps consuming messages from kafka brokers to do auditing. Currently, Chaperone has been deployed to audit messages from kafka-rest-proxy, regional and aggregate kafka tiers. All these metrics are stored into database, and topic owners can query them through a web service to check whether their topics are well-served.

### Future plans of integrating with Mirrormaker

It’s always better to extend the visibility of Chaperone without sacrificing auditing accuracy. Thus, as our next step, we will put AuditLibrary into MirrorMaker in order that we can tell which particular mirroring channel has lost or duplicated messages.


[C-1] http://www.slideshare.net/JonBringhurst/kafka-audit-kafka-meetup-january-27th-2015 