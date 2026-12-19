import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

enum Tier{
    FREE,
    PREMIUM
}

class User{
    String userId;
    Tier tier;

    public User(String userId, Tier tier) {
        this.userId = userId;
        this.tier = tier;
    }
}


class RateLimiterService{
    //user tier -> which RateLimiter?
    HashMap<Tier, RateLimiter> rateLimiters = new HashMap<>();

    public RateLimiterService(){
        rateLimiters.put(
                Tier.FREE,
                RateLimiterFactory.getRateLimiter(
                        new RateLimiterConfig(10,5), //10req/min
                        RateLimiterType.FIXED_WINDOW)
        );
        rateLimiters.put(
                Tier.PREMIUM,
                RateLimiterFactory.getRateLimiter(
                        new RateLimiterConfig(60,10), //100req/min
                        RateLimiterType.TOKEN_BUCKET)
        );
    }

    boolean allowRequest(User user){
        RateLimiter rateLimiter = rateLimiters.get(user.tier);
        if (rateLimiter == null){
            throw new IllegalArgumentException("No RL configured for this tier");
        }
        return rateLimiter.allowRequest(user.userId);
    }
}



enum RateLimiterType{
    FIXED_WINDOW,
    TOKEN_BUCKET
}


class RateLimiterConfig{
    int windowInSecond;
    int maxRequest;

    public RateLimiterConfig(int windowInSecond, int maxRequest) {
        this.windowInSecond = windowInSecond;
        this.maxRequest = maxRequest;
    }
}


abstract class RateLimiter{
    RateLimiterType type;
    RateLimiterConfig config;

    public RateLimiter(RateLimiterType type, RateLimiterConfig config) {
        this.type = type;
        this.config = config;
    }

    abstract boolean allowRequest(String userId);
}


class TokenBucket extends RateLimiter{


    Map<String, Integer> tokens = new ConcurrentHashMap<>(); //userId -> #tokens in bucket
    Map<String, Long> lastRefillTime = new HashMap<>(); //System.currentTimeMillis() to get the current timestamp in milliseconds return Long

    //simultaneous req from user1 & user2 -> thread safe both will access its individual tokens
    //simultaneous req from user1 & user2 -> can lead to race conding bcz both will access same userId-> token entry of map -> hence use ConcurrentHashMap


    public TokenBucket(RateLimiterType type, RateLimiterConfig config) {
        super(type, config);
    }

    @Override
    boolean allowRequest(String userId) {
        Boolean[] allowed = {false};
        Long now = System.currentTimeMillis();

        tokens.compute(userId, (id, oldTokens) ->{
            int currentTokens = refillTokens(id, now);
            if (currentTokens>0){
                allowed[0] = true;
                return currentTokens-1; //consume 1 token for this request
            }else{
                return currentTokens;
            }
        });

        return allowed[0];
    }

    /*time: 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14
                |                            |
               refill                      refill
       elapsed time => 14-2 = 12
       refill rate = window/maxReq  = 60 sec / 10 req = 6
       new tokens in elapsed time = 12 /6 = 2
     */

    private int refillTokens(String userId, long now) {
        double refillRate = (double) config.windowInSecond/ config.maxRequest;

        lastRefillTime.putIfAbsent(userId, now); //first time req hit
        long lastRefill = lastRefillTime.get(userId);

        long elapsedSeconds = (now - lastRefill) / 1000;
        int refillTokens = (int) (elapsedSeconds / refillRate);
        int currentTokens = tokens.getOrDefault(userId, config.maxRequest);
        currentTokens = Math.min(config.maxRequest, currentTokens + refillTokens);

        if (refillTokens > 0) lastRefillTime.put(userId, now);
        return currentTokens;
    }
}

class FixedWindowRL extends RateLimiter{

    //userId -> no of accepted request in current window
    Map<String, Integer> requestCount = new ConcurrentHashMap<>();

    //userId -> window ID when request was last made
    Map<String, Long> windowStart = new HashMap<>();

    public FixedWindowRL(RateLimiterType type, RateLimiterConfig config) {
        super(type, config);
    }

    @Override
    boolean allowRequest(String userId) {
        Boolean []allowed = {false};

        requestCount.compute(userId, (id, count)->{

            //fetch the current window ID
            Long currentWindow = (System.currentTimeMillis()/1000)/config.windowInSecond;

            Long lastRequestWindow = windowStart.get(id);

            //New user or previous window has expired
            if (lastRequestWindow == null || !currentWindow.equals(lastRequestWindow)){
                windowStart.put(id, currentWindow);
                allowed[0] = true;
                return 1;
            }

            //same window & req limit not reached
            if (count<config.maxRequest){
                allowed[0] = true;
                return count+1;
            }

            //same window & req limit reached -> reject the req allowed = false and keep the counter unchanged
            return count;

        });
        return allowed[0];

    }
}



class RateLimiterFactory{
    public static RateLimiter getRateLimiter(RateLimiterConfig config, RateLimiterType type){
        if (type.equals(RateLimiterType.FIXED_WINDOW)){
            return new FixedWindowRL(type, config);
        }
        else {
            return new TokenBucket(type, config);
        }
    }
}



public class Main{
    public static void main(String []args) throws InterruptedException {
        //create user
        User premiumUser = new User("premU", Tier.PREMIUM);
        User freeUser = new User("freeU", Tier.FREE);

        //RLService
        RateLimiterService rateLimiterService = new RateLimiterService();

        for (int i=0;i<=15;i++){
            boolean allowed = rateLimiterService.allowRequest(freeUser);
            System.out.println("Request "+ i+" for FREE user: "+ (allowed?"ALLOWED":"NOT ALLOWED"));
            Thread.sleep(1000); // simulate delay between requests
        }

        for (int i=0;i<=120;i++){
            boolean allowed = rateLimiterService.allowRequest(premiumUser);
            System.out.println("Request "+ i+" for PREMIUM user: "+ (allowed?"ALLOWED":"NOT ALLOWED"));
            Thread.sleep(1000); // simulate delay between requests
        }
    }

}