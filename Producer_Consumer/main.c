#include <pthread.h>
#include <stdio.h>
#include <unistd.h>
#include <signal.h>
#include <stdlib.h>

#define FULL_BUCKET 16

int curr_items = 0;
pthread_cond_t consumer_cond;
pthread_cond_t producer_cond;
pthread_mutex_t mutex;

#define NUM_PRODUCERS 4
#define NUM_CONSUMERS 2

pthread_t producer[NUM_PRODUCERS];
pthread_t consumer[NUM_CONSUMERS];

/*cancel all threads of producers and consumers*/ 
void signal_handler(int sig){
    printf("\nShuting off all producer & consumers\n");
    
    for(int i = 0; i < NUM_PRODUCERS; i++){
        pthread_cancel(producer[i]);
    }
    
    for(int i = 0; i < NUM_CONSUMERS; i++){
        pthread_cancel(consumer[i]);
    }
    
    printf("ALL PRODUCERS & CONSUMERS WILL BE CLOSED ONCE HIT CANCELLATION POINT\n");

}
/*produces one item and takes 1 sec for it (sleep(1))*/
void* producer_handler(void* args){
    int id = *((int*)args);
    free(args);
    
    while(1){
        pthread_mutex_lock(&mutex);
        
        pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL);  /* doing this before while loop as ptrhead_cond_wait is aslo a 
                                                             cancellation point */
        
        while(curr_items ==  FULL_BUCKET){
            pthread_cond_wait(&producer_cond, &mutex);
        }
        
        curr_items++;  
        printf("[Producer %d]: I m producing now.. ITEMS count : %d \n", id, curr_items);
        pthread_cond_signal(&consumer_cond);
        
        sleep(1);
        pthread_mutex_unlock(&mutex);  
        
        pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);
        pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, NULL);
        
        sleep(1); // for other produxer/consumer to have the mutex and also act as a cancellation point iF any cancel req is present.
        
           
    }
    
    return NULL;    
}

void* consumer_handler(void* args){
    int id = *((int*)args);
    free(args);
    
    while(1){
        
        pthread_mutex_lock(&mutex);
        
        pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL);  /* doing this before while loop as ptrhead_cond_wait is aslo a 
                                                             cancellation point */
        
        while(curr_items == 0){
            pthread_cond_wait(&consumer_cond, &mutex);
        }

        curr_items--;
        printf("[Consumer %d]: I m consuming now ITEMS count: %d\n", id, curr_items);
        
        pthread_cond_signal(&producer_cond);
        sleep(1);
        
        pthread_mutex_unlock(&mutex);
        
        pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);
        pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, NULL);
        
        sleep(1);        
    }
    
    return NULL;   

}


int main(){
    
    pthread_cond_init(&consumer_cond, NULL);
    pthread_cond_init(&producer_cond, NULL);
    pthread_mutex_init(&mutex, NULL);
    
    if(signal(SIGINT, signal_handler) == SIG_ERR){
        perror("signbal() failed\n");
    }
    
    
    for(int i = 0; i< NUM_PRODUCERS; i++){
        int* num  = (int*)malloc(sizeof(int));
        *num = i;
        if(pthread_create(&producer[i], NULL, producer_handler, (int*)num) != 0){
            perror("thread creation failed\n");
            return 1;
        }
    }
    
    for(int i = 0; i<NUM_CONSUMERS; i++){
        int* num  = (int*)malloc(sizeof(int));
        *num = i;
        if(pthread_create(&consumer[i], NULL, consumer_handler, (int*)num) != 0){
            perror("thread creation failed\n");
        }
    }
    
    for(int i = 0; i< 4; i++){
        pthread_join(producer[i], NULL);
    }
    for(int i = 0; i< 2; i++){
       pthread_join(consumer[i], NULL);
    }
    
    pthread_mutex_destroy(&mutex);
    pthread_cond_destroy(&consumer_cond);
    pthread_cond_destroy(&producer_cond);
    
    return 0;
}