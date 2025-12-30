package com.sundaram.kafka_producer_example.service;

import com.sundaram.kafka_producer_example.dto.Customer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {
    @Autowired
    private KafkaTemplate<String,Object> template;
    public void sendMessage(String message){
       CompletableFuture<SendResult<String,Object>> future=template.send("producer-topic",message);
       future.whenComplete((result,ex)->{
           if(ex==null){
               System.out.println("Sent message=["+message+"] with offset=["+result.getRecordMetadata().offset()+"]");
           }
           else{
               System.out.println("Unable to send message=["+message+ "] due to: "+ ex.getMessage());
           }
       });
    }
    public void sendEventToTopic(Customer customer){
        CompletableFuture<SendResult<String,Object>> future=template.send("producer-topic1",customer);
        future.whenComplete((result,ex)->{
            if(ex==null){
                System.out.println("Sent message=["+customer.toString()+"] with offset=["+result.getRecordMetadata().offset()+"]");
            }
            else{
                System.out.println("Unable to send message=["+customer.toString()+ "] due to: "+ ex.getMessage());
            }
        });
    }
}
