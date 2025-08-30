package com.tqz.rocketmq.transaction;

/**
 * <p>
 * RocketMQ常量类
 * </p>
 * @author tian
 * @since 2021/2/13 19:49
 */
public class Constant {

    /**
     * Name Server 地址
     */
    public static final String NAME_SERVER_ADDR = "localhost:9876";

    /**
     * producer的组名称
     */
    public static final String PRODUCER_GROUP = "testProducerGroup";

    /**
     * consumer的组名称
     */
    public static final String CONSUMER_GROUP = "testConsumerGroup";

    /**
     * topic的名称
     */
    public static final String TOPIC = "order_tx_topic";
}
