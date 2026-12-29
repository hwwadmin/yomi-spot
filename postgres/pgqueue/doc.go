// Package pgqueue 声明 PostgreSQL 标准队列和已有业务表的接入契约。
// 两条路径均由调度端通过授权事务发布重试安排，未安装或范围不明时禁止新增领取。
// 已有表的 Worker 装配独立在 tableworker 子包，控制和生产入口不依赖 Worker。
package pgqueue
