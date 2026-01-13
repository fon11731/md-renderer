const express = require('express')
const fs = require('fs')
const path = require('path')
const cors = require('cors')

// 创建Express应用
const app = express()
const PORT = 7000 // 服务端口（可根据需要修改）

// 中间件配置
app.use(cors()) // 跨域支持
app.use(express.json()) // JSON解析
app.use(express.static(path.join(__dirname, 'dist'))) // 托管前端静态文件

// 配置项（根据你的实际路径修改）
const MD_FILE_PATH = path.join(__dirname, 'docs', 'content.md') // MD文件路径
const CLEAN_INTERVAL = 30 * 1000 // 无效连接清理间隔（30秒）
const SSE_TIMEOUT = 60 * 1000 // SSE连接超时时间（60秒）

// ==================== 核心：SSE客户端管理（防堆积） ====================
// 存储活跃SSE客户端：key=clientId，value={ res: 响应对象, createTime: 创建时间 }
const sseClients = new Map()
let clientIdCounter = 1

// 定时清理无效SSE连接（长期运行核心）
setInterval(() => {
    const now = Date.now()
    let cleanedCount = 0

    // 遍历所有客户端，清理超时/已关闭的连接
    sseClients.forEach(({ res, createTime }, clientId) => {
        if (res.finished || (now - createTime) > SSE_TIMEOUT) {
            sseClients.delete(clientId)
            cleanedCount++
            console.log(`[SSE 清理] 无效连接${clientId}（超时/已关闭）`)
        }
    })

    // 打印清理日志（仅当有清理时）
    if (cleanedCount > 0) {
        console.log(`[SSE 清理] 共清理${cleanedCount}个无效连接，当前在线：${sseClients.size}`)
    }
}, CLEAN_INTERVAL)

// ==================== 接口：读取MD文件 ====================
app.get('/api/read-md', (req, res) => {
    try {
        // 检查MD文件是否存在
        if (!fs.existsSync(MD_FILE_PATH)) {
            // 确保docs目录存在
            if (!fs.existsSync(path.dirname(MD_FILE_PATH))) {
                fs.mkdirSync(path.dirname(MD_FILE_PATH), { recursive: true })
            }
            // 创建空MD文件
            fs.writeFileSync(MD_FILE_PATH, '# 欢迎使用MD文档预览\n> 请修改 docs/content.md 文件查看效果', 'utf8')
            return res.json({ content: '# 欢迎使用MD文档预览\n> 请修改 docs/content.md 文件查看效果' })
        }

        // 读取MD文件内容
        const content = fs.readFileSync(MD_FILE_PATH, 'utf8')
        res.json({ content })
    } catch (err) {
        console.error('[接口错误] /api/read-md：', err)
        res.status(500).json({ content: `# 读取MD文件失败\n> ${err.message}` })
    }
})

// ==================== 接口：SSE实时监听MD变化 ====================
app.get('/api/watch-md', (req, res) => {
    // SSE响应头配置
    res.setHeader('Content-Type', 'text/event-stream')
    res.setHeader('Cache-Control', 'no-cache')
    res.setHeader('Connection', 'keep-alive')
    res.setHeader('Access-Control-Allow-Origin', '*')

    // 生成唯一客户端ID
    const clientId = `client-${clientIdCounter++}`
    // 存储客户端信息（用于后续管理）
    sseClients.set(clientId, {
        res,
        createTime: Date.now()
    })
    console.log(`[SSE] 客户端${clientId}已连接，当前在线：${sseClients.size}`)

    // 断开连接处理（仅执行1次，防重复日志）
    const handleDisconnect = () => {
        if (sseClients.has(clientId)) {
            sseClients.delete(clientId)
            console.log(`[SSE] 客户端${clientId}已断开，当前在线：${sseClients.size}`)
        }
    }

    // 绑定断开事件（once：仅执行1次，避免重复触发）
    req.once('close', handleDisconnect)
    req.once('finish', handleDisconnect)
    req.once('error', handleDisconnect)

    // 响应关闭时兜底清理
    res.on('close', handleDisconnect)

    // 监听MD文件变化，推送给所有活跃客户端
    const watcher = fs.watch(MD_FILE_PATH, (eventType) => {
        if (eventType === 'change') {
            try {
                const content = fs.readFileSync(MD_FILE_PATH, 'utf8')
                // 仅给活跃客户端推送更新
                sseClients.forEach(({ res }) => {
                    res.write(`data: ${JSON.stringify({ type: 'fileChanged', content })}\n\n`)
                })
            } catch (err) {
                console.error('[SSE 错误] 监听MD变化：', err)
            }
        }
    })

    // 客户端断开时，关闭文件监听（防内存泄漏）
    req.on('close', () => {
        watcher.close()
    })
})

// ==================== 前端页面路由（兜底） ====================
// 所有未匹配的路由，返回前端index.html（Vue路由兼容）
app.get('*', (req, res) => {
    res.sendFile(path.join(__dirname, 'dist', 'index.html'))
})

// ==================== 启动服务 ====================
app.listen(PORT, '0.0.0.0', () => {
    console.log(`✅ 后端服务启动成功！`)
    console.log(`✅ 访问地址：http://0.0.0.0:${PORT}`)
    console.log(`✅ MD文件路径：${MD_FILE_PATH}`)
    console.log(`✅ SSE无效连接清理：每${CLEAN_INTERVAL / 1000}秒执行1次，超时时间${SSE_TIMEOUT / 1000}秒`)
})

// 全局错误捕获
process.on('uncaughtException', (err) => {
    console.error('[全局错误] 未捕获异常：', err)
})

process.on('unhandledRejection', (reason, promise) => {
    console.error('[全局错误] 未处理的Promise拒绝：', promise, '原因：', reason)
})