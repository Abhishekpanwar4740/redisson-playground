package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.RPatternTopicReactive;
import org.redisson.api.RTopicReactive;
import org.redisson.api.listener.PatternMessageListener;
import org.redisson.client.codec.StringCodec;

public class PubSubTest extends BaseTest{
    @Test
    public void subscriber1(){
        RPatternTopicReactive topic=this.client.getPatternTopic("slack*", StringCodec.INSTANCE);
        topic.addListener(String.class, new PatternMessageListener<String>() {
                    @Override
                    public void onMessage(CharSequence pattern, CharSequence topic, String msg) {
                        System.out.println(pattern+" : "+topic+" : "+msg);
                    }
                })
                .subscribe();
        sleep(60000);
    }
    @Test
    public void subscriber2(){
        RTopicReactive topic=this.client.getTopic("slack-room", StringCodec.INSTANCE);
        topic.getMessages(String.class)
                .doOnError(System.out::println)
                .doOnNext(msg-> System.out.println("Subscriber 1 received: "+msg))
                .subscribe();
        sleep(60000);
    }
}
