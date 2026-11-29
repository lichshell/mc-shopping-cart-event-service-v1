# Shopping cart event service v1

> <b>Prerequisites : </b> <br>
KRaft cluster  contains 3 * controllers, 3 * brokers, 1 * Schema Registry and 1 * Kafka UI. 
A target Spring Boot app uses kraft cluster.

> <b>Application : </b> <br>
A Spring Boot app emits shopping cart events to a 3-broker KRaft cluster via three modes (real-time, 
batch, micro-batch), each mode has a JSON Schema topic and a plain String topic.


> 📌 Tips: the list of techniques... <br>
&#9678; Block http threads <br>
&#9678; Optimised Record Implementation <br>
&#9678; Switch on/off topics creation <br>
&#9678; Multi message serialize type [2 versions] <br>
