/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.opengoofy.index12306.biz.ticketservice.mq.consumer;

import cn.hutool.core.util.StrUtil;
import com.alibaba.fastjson2.JSON;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.opengoofy.index12306.biz.ticketservice.common.constant.TicketRocketMQConstant;
import org.opengoofy.index12306.biz.ticketservice.dto.domain.RouteDTO;
import org.opengoofy.index12306.biz.ticketservice.dto.req.CancelTicketOrderReqDTO;
import org.opengoofy.index12306.biz.ticketservice.mq.domain.MessageWrapper;
import org.opengoofy.index12306.biz.ticketservice.mq.event.DelayCloseOrderEvent;
import org.opengoofy.index12306.biz.ticketservice.remote.TicketOrderRemoteService;
import org.opengoofy.index12306.biz.ticketservice.remote.dto.TicketOrderDetailRespDTO;
import org.opengoofy.index12306.biz.ticketservice.remote.dto.TicketOrderPassengerDetailRespDTO;
import org.opengoofy.index12306.biz.ticketservice.service.SeatService;
import org.opengoofy.index12306.biz.ticketservice.service.TrainStationService;
import org.opengoofy.index12306.biz.ticketservice.service.handler.ticket.dto.TrainPurchaseTicketRespDTO;
import org.opengoofy.index12306.biz.ticketservice.service.handler.ticket.tokenbucket.TicketAvailabilityTokenBucket;
import org.opengoofy.index12306.framework.starter.cache.DistributedCache;
import org.opengoofy.index12306.framework.starter.common.toolkit.BeanUtil;
import org.opengoofy.index12306.framework.starter.convention.result.Result;
import org.opengoofy.index12306.framework.starter.idempotent.annotation.Idempotent;
import org.opengoofy.index12306.framework.starter.idempotent.enums.IdempotentSceneEnum;
import org.opengoofy.index12306.framework.starter.idempotent.enums.IdempotentTypeEnum;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.opengoofy.index12306.biz.ticketservice.common.constant.RedisKeyConstant.TRAIN_STATION_REMAINING_TICKET;

/**
 * 延迟关闭订单消费者：处理"下单后超时未支付"的订单，回收座位与库存。
 *
 * <p>为什么需要它：
 * 下单成功时会先占座（t_seat.seat_status = LOCKED）并扣减余票缓存/令牌，
 * 用户在限定时间内不付款，票就必须还回库存，否则这张票永远卡在"未支付"状态。
 *
 * <p>为什么用延迟消息而不是定时扫表：
 * t_order 做了分库分表（user_id + order_sn 复合分片），定时任务要扫 16 张物理表，
 * 既有扫描延迟又不精确；改成下单时投递一条延迟消息，由 Broker 到点唤醒消费者，
 * 无需扫表、定时精确。延迟等级见 DelayCloseOrderSendProduce#delayLevel（14 级 = 30 分钟）。
 *
 * <p>消息流转：
 * <pre>
 *   OrderServiceImpl#createTicketOrder
 *     → DelayCloseOrderSendProduce（delayLevel = 14，即 30 分钟后投递）
 *     → Topic: index12306_order-service_delay-close-order_topic
 *     → 本消费者 onMessage
 * </pre>
 *
 * <p>核心判断：不是"关单"，而是"该不该还原"。
 * 先远程调用订单服务关单，用返回值区分两种结局：
 * <ul>
 *     <li>返回 true  → 刚刚真的从"待支付"关成了"已关闭"，此时才需要还原库存</li>
 *     <li>返回 false → 用户已付款 / 订单早已关闭，直接 return，绝不能还原</li>
 * </ul>
 * 如果漏了这个判断，会把已支付订单的座位退回库存，造成超卖。
 *
 * <p>还原动作分三层，顺序不可乱（与下单时的扣减顺序镜像）：
 * <ol>
 *     <li>t_seat：座位状态 LOCKED → AVAILABLE（区间集合与下单锁座保持一致）</li>
 *     <li>Redis 余票缓存：对重叠区间的每个席别做 HINCRBY +n</li>
 *     <li>Redis 令牌桶：Lua 脚本原子回滚令牌</li>
 * </ol>
 * 任意一步失败都向外抛异常，让 RocketMQ 重试（失败进死信队列），绝不能吞掉，
 * 否则座位和库存会永久丢失且无人知晓。
 *
 * <p>注意：本类的幂等并不来自下面的 {@link Idempotent} 注解，而是来自订单状态机
 * （{@code closeTickOrder} 只允许 PENDING_PAYMENT → CLOSED 转移一次）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        // 监听的 Topic：下单时投递延迟消息用的同一个 Topic
        topic = TicketRocketMQConstant.ORDER_DELAY_CLOSE_TOPIC_KEY,
        // 只消费该 Tag 的消息，同一个 Topic 下可能还有其他业务的延迟消息
        selectorExpression = TicketRocketMQConstant.ORDER_DELAY_CLOSE_TAG_KEY,
        // 消费者组：同一组内多个实例均分消息，天然避免同一条消息被两个实例同时消费
        consumerGroup = TicketRocketMQConstant.TICKET_DELAY_CLOSE_CG_KEY
)
public class DelayCloseOrderConsumer implements RocketMQListener<MessageWrapper<DelayCloseOrderEvent>> {

    /** 座位服务：负责把 t_seat 里被锁的座位释放回 AVAILABLE */
    private final SeatService seatService;
    /** 订单服务（Feign）：负责真正关单，并返回"本次是否真的关闭了" */
    private final TicketOrderRemoteService ticketOrderRemoteService;
    /** 站点服务：计算与该订单区间重叠的所有区间，保证解锁区间与锁座时完全一致 */
    private final TrainStationService trainStationService;
    /** 分布式缓存：操作余票缓存 hash */
    private final DistributedCache distributedCache;
    /** 余票令牌桶：回滚下单时扣掉的令牌 */
    private final TicketAvailabilityTokenBucket ticketAvailabilityTokenBucket;

    /**
     * 缓存更新模式开关：
     * <ul>
     *     <li>空值（默认）：由本消费者直接改 Redis，即"直连模式"</li>
     *     <li>{@code binlog}：本消费者不碰 Redis，交由 Canal 监听订单表 binlog 后统一更新</li>
     * </ul>
     * 两套方案互斥，避免同一次关单被回补两次。
     */
    @Value("${ticket.availability.cache-update.type:}")
    private String ticketAvailabilityCacheUpdateType;

    // 幂等（MQ 场景）：框架用 Lua SET NX GET PX 写入消费状态键，
    //   - 值 CONSUMING("0")：上一条还在处理中 → 抛异常，让 MQ 延迟重试
    //   - 值 CONSUMED("1") ：已处理完成 → 直接当成功丢弃，不重复执行业务
    //   消费成功后 postProcessing 会把键覆盖为 CONSUMED 并保留 keyTimeout(7200s)，
    //   所以 2 小时内的重复投递能被挡住；超过 2 小时后键过期，会重新消费。
    // 最终兜底仍是订单状态机：closeTickOrder 第二次调用必然返回 false。
    @Idempotent(
            uniqueKeyPrefix = "index12306-ticket:delay_close_order:",
            key = "#delayCloseOrderEventMessageWrapper.getKeys()+'_'+#delayCloseOrderEventMessageWrapper.hashCode()",
            type = IdempotentTypeEnum.SPEL,
            scene = IdempotentSceneEnum.MQ,
            keyTimeout = 7200L
    )
    @Override
    public void onMessage(MessageWrapper<DelayCloseOrderEvent> delayCloseOrderEventMessageWrapper) {
        log.info("[延迟关闭订单] 开始消费：{}", JSON.toJSONString(delayCloseOrderEventMessageWrapper));
        // MessageWrapper 是统一的消息信封（keys / message / uuid / timestamp），
        // 业务载荷在 getMessage() 里，这里取出本次要关的订单事件
        DelayCloseOrderEvent delayCloseOrderEvent = delayCloseOrderEventMessageWrapper.getMessage();
        String orderSn = delayCloseOrderEvent.getOrderSn();

        // ---- 第一步：调订单服务关单，并拿到"本次是否真的关闭了" ----
        // 返回值 Boolean 是整个方法的判断依据：
        //   true  → 刚刚从 PENDING_PAYMENT 关成 CLOSED，需要还原座位和库存
        //   false → 已经支付 / 早已关闭，什么都不用做
        Result<Boolean> closedTickOrder;
        try {
            closedTickOrder = ticketOrderRemoteService.closeTickOrder(new CancelTicketOrderReqDTO(orderSn));
        } catch (Throwable ex) {
            // 远程调用本身失败（超时、连接拒绝、订单服务 5xx）：抛出让 MQ 重试
            log.error("[延迟关闭订单] 订单号：{} 远程调用订单服务失败", orderSn, ex);
            throw ex;
        }

        // 两个前置条件都满足才做还原：
        //   1) Result.success —— Feign 调用成功（业务上没抛异常）
        //   2) 非 binlog 模式 —— binlog 模式下缓存由 Canal 统一回补，这里不能重复做
        if (closedTickOrder.isSuccess() && !StrUtil.equals(ticketAvailabilityCacheUpdateType, "binlog")) {
            // 关键分支：用户已在限定时间内付款（或订单已被其他路径关闭）
            // 此时订单状态不是 PENDING_PAYMENT，closeTickOrder 返回 false。
            // 必须直接退出——否则会把已支付订单占用的座位退回库存，导致超卖。
            if (!closedTickOrder.getData()) {
                log.info("[延迟关闭订单] 订单号：{} 用户已支付订单", orderSn);
                return;
            }

            // ---- 第二步：从消息载荷里取还原所需信息 ----
            // 注意：座位明细来自消息体（下单时一起投递），不是消费时回查数据库。
            // 好处是免一次远程查询；代价是消息体若与库不一致，解锁会打偏。
            String trainId = delayCloseOrderEvent.getTrainId();
            String departure = delayCloseOrderEvent.getDeparture();
            String arrival = delayCloseOrderEvent.getArrival();
            List<TrainPurchaseTicketRespDTO> trainPurchaseTicketResults = delayCloseOrderEvent.getTrainPurchaseTicketResults();

            // ---- 2.1 还原数据库座位：LOCKED → AVAILABLE ----
            // unlock 内部用 listTakeoutTrainStationRoute 算出"与该区间重叠的所有区间"，
            // 逐个把 (车次 + 车厢 + 座位号 + 起止站) 对应的 seat_status 改回 0。
            // 区间集合必须与下单时锁座的集合完全对称：买一张北京南→南京南会锁 7 个区间，
            // 这里也必须解锁 7 个，少一个就会留下永久脏锁。
            try {
                seatService.unlock(trainId, departure, arrival, trainPurchaseTicketResults);
            } catch (Throwable ex) {
                // 座位没解锁成功就不能继续：此时抛出，MQ 重试，避免"缓存已回补但座位还锁着"
                log.error("[延迟关闭订单] 订单号：{} 回滚列车DB座位状态失败", orderSn, ex);
                throw ex;
            }

            // ---- 2.2 回补 Redis 余票缓存 + 2.3 回滚令牌桶 ----
            try {
                StringRedisTemplate stringRedisTemplate = (StringRedisTemplate) distributedCache.getInstance();
                // 按席别分组并计数：例如 2 张二等座 → {2=2}，后面按这个数量回补
                Map<Integer, List<TrainPurchaseTicketRespDTO>> seatTypeMap = trainPurchaseTicketResults.stream()
                        .collect(Collectors.groupingBy(TrainPurchaseTicketRespDTO::getSeatType));
                // 再算一次重叠区间，与 2.1 使用同一个方法，保证加减对称
                List<RouteDTO> routeDTOList = trainStationService.listTakeoutTrainStationRoute(trainId, departure, arrival);
                routeDTOList.forEach(each -> {
                    // 余票缓存的 key 结构：train_station_remaining_ticket:{车次}_{出发站}_{到达站}，Hash 内按席别存数量
                    String keySuffix = StrUtil.join("_", trainId, each.getStartStation(), each.getEndStation());
                    seatTypeMap.forEach((seatType, trainPurchaseTicketRespDTOList) -> {
                        // HINCRBY +n：与下单时的 -n 镜像操作
                        // TODO 该操作非幂等：若 2.3 失败导致整条消息重试，这里会再加一次（缓存虚高 → 少卖），
                        //      应改为按 order_sn 记录"已还原"标记后再执行
                        stringRedisTemplate.opsForHash()
                                .increment(TRAIN_STATION_REMAINING_TICKET + keySuffix, String.valueOf(seatType), trainPurchaseTicketRespDTOList.size());
                    });
                });
                // 令牌桶回滚：先做一次类型转换，因为 rollbackInBucket 要的是订单详情结构
                // （令牌桶只依赖 车次 + 区间 + 席别 + 数量，与业务载体无关）
                TicketOrderDetailRespDTO ticketOrderDetail = BeanUtil.convert(delayCloseOrderEvent, TicketOrderDetailRespDTO.class);
                ticketOrderDetail.setPassengerDetails(BeanUtil.convert(delayCloseOrderEvent.getTrainPurchaseTicketResults(), TicketOrderPassengerDetailRespDTO.class));
                // Lua 脚本原子回滚：内部会跳过已被扣成负数的脏值，避免凭空造票
                ticketAvailabilityTokenBucket.rollbackInBucket(ticketOrderDetail);
            } catch (Throwable ex) {
                log.error("[延迟关闭订单] 订单号：{} 回滚列车Cache余票失败", orderSn, ex);
                throw ex;
            }
        }
    }
}
