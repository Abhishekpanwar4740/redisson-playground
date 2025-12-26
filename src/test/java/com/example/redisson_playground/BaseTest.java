package com.example.redisson_playground;

import com.example.redisson_playground.config.RedissonConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.redisson.api.RedissonReactiveClient;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class BaseTest {
    private RedissonConfig redissonConfig=new RedissonConfig();
    protected RedissonReactiveClient client;

    @BeforeAll
    public  void setClient(){
        this.client= redissonConfig.getReactiveClient();
    }

    @AfterAll
    public void shutdownClient(){
        this.client.shutdown();
    }
    protected void sleep(int millis){
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
