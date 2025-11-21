const {
  Subject,
  interval,
  merge,
  groupBy,
  mergeMap,
  scan,
  map,
  filter,
  distinctUntilChanged,
} = require('rxjs');
const { ObjectId } = require('bson');
const fs = require('fs');
const path = require('path');

// ===== 基础对象 =====
class DeviceEvent {
  constructor(pId, eventType) {
    this.pId = pId;
    this.eventType = eventType;
  }
}

class DeviceSession {
  constructor(pId, onlineTime, lastTime, isActive, sessionId = '', eventType = 'heartbeat') {
    this.pId = pId;
    this.onlineTime = onlineTime;
    this.lastTime = lastTime;
    this.isActive = isActive;
    this.sessionId = sessionId;
    this.eventType = eventType;
  }
}

// ===== 跟踪器 =====
class DeviceStatusTracker {
  constructor(snapshotPath = 'state.json') {
    this.HEARTBEAT_TIMEOUT = 60_000;      // 60 s 离线阈值
    this.REONLINE_THRESHOLD = 5 * 60_000; // 5 分钟重上线门限
    this.SNAP_INTERVAL = 60_000;          // 60 s 全量快照
    this.MAX_AGE = 90_000;                // 快照超过 90 s 丢弃
    this.snapshotPath = path.resolve(snapshotPath);

    this.eventSubject$ = new Subject();
    // 时间轮 [60]
    this.wheel = Array.from({ length: 60 }, () => new Set());
    // 未来 60 s 内需被扫描的设备库
    this.dev = new Map(); // pId -> {slot, lastTime, sessionId}

    // 懒探测防重入（可选，避免连续狂点）
    this.probing = new Set();
    this.pointer = 0;
    this.lastSnapTime = 0;
  }

  /**
   * 主入口：先恢复状态，再启动业务流
   */
  startTracking() {
    this._restoreSync(); // 阻塞恢复
    const changes$ = this._createStream();
    changes$.subscribe({
      next: (s) => this._notify(s),
      error: (e) => console.error('Tracker error', e),
    });
    this._startSnapshotTimer(); // 异步定时快照
    return changes$;
  }

  /**
   * 停止跟踪
   */
  stopTracking() {
    this.eventSubject$.complete();
    if (this.snapTimer) clearTimeout(this.snapTimer);
  }

  /**
   * 发送设备事件
   * @param {string} pId - 设备 ID
   * @param {string} eventType - 事件类型
   */
  sendEvent(pId, eventType) {
    this.eventSubject$.next(new DeviceEvent(pId, eventType));
  }

  /**
   * 实时查询节点状态
   * 内存有 → 立即返回
   * 内存无 → 发探测事件并返回探测中标识
   */
  getDeviceStatus(pId) {
    const meta = this.dev.get(pId);
    if (meta) {
        // 在线，立即返回
      return {
        pId,
        isActive: true,
        sessionId: meta.sessionId,
        lastTime: new Date(meta.lastTime),
        onlineTime: new Date(meta.lastTime - this.HEARTBEAT_TIMEOUT), // 近似
        eventType: 'online',
      };
    }
    // 内存没有，懒探测
    if (!this.probing.has(pId)) {
      this.probing.add(pId);
      this.sendEvent(pId, 'probe');
      // 3 秒后清除防重入
      setTimeout(() => this.probing.delete(pId), 3000);
    }
    return {
      pId,
      isActive: false,
      sessionId: '',
      lastTime: null,
      onlineTime: null,
      eventType: 'probing' // 调用方可据此提示"探测中"
    };
  }
  /**
   * 发送设备离线事件
   * @param {string} pId - 设备 ID
   */
  sendDeviceOffline(pId) {
    this.sendEvent(pId, 'off');
  }

  /**
   * 业务流组装
   * @returns {Observable} 设备状态变化流
   */
  _createStream() {
    const immediate$ = this.eventSubject$.pipe(
      groupBy((e) => e.pId),
      mergeMap((g) => this._processImmediate(g))
    );
    const offline$ = this._processOffline();
    return merge(immediate$, offline$).pipe(
      filter((s) => s.eventType !== 'heartbeat'),
      distinctUntilChanged((a, b) =>
        b.eventType === 'probe' ||
        (a.pId === b.pId &&
          a.isActive === b.isActive &&
          a.eventType === b.eventType
        )
      )
    );
  }

  /**
   * 立即事件处理（含 5 分钟门限）
   * @param {Observable} group$ - 设备分组流
   * @returns {Observable} 处理后的设备状态流
   */
  _processImmediate(group$) {
    return group$.pipe(
      scan((accMap, event) => {
        // accMap 中仅有一个设备的信息，在流生命周期内存储的历史最新一次的数据快照

        switch (event.eventType) {
          case 'probe':
            return this._handleProbeEvent(accMap, event);
          case 'off':
            return this._handleOfflineEvent(accMap, event);
          default:
            return this._handleGeneralEvent(accMap, event);
        }

      }, new Map()),
      map((m) => m.values().next().value)
    );
  }

  /**
   * 处理探测事件
   * @param {Map} accMap - 累加器映射
   * @param {DeviceEvent} event - 设备事件
   * @returns {Map} 更新后的累加器映射
   */
  _handleProbeEvent(accMap, event) {
    const old = accMap.get(event.pId);
    if (!old || !this.dev.has(event.pId)) return accMap;
    // 纯离线快照，时间戳不变（仅状态置为离线，不更新 lastTime）
    const refreshed = new DeviceSession(
      old.pId,
      old.onlineTime,
      old.lastTime,
      false,
      old.sessionId,
      'probe' // 事件类型 = probe
    );
    accMap.set(event.pId, refreshed);
    return accMap;
  }

  /**
   * 处理离线事件
   * @param {Map} accMap - 累加器映射
   * @param {DeviceEvent} event - 设备事件
   * @returns {Map} 更新后的累加器映射
   */
  _handleOfflineEvent(accMap, event) {
    const old = accMap.get(event.pId);
    if (!old) return accMap; // 从未在线 → 忽略
    // 生成离线快照（时间戳用现在，但 lastTime 保持旧值，不污染心跳计时）
    const offlineNow = new DeviceSession(
      old.pId,
      old.onlineTime,
      old.lastTime, // 不改最后心跳，仅标状态
      false,
      old.sessionId,
      'offline' // 下游枚举保持 offline
    );
    accMap.set(event.pId, offlineNow);
    // 立即从时间轮摘除，避免 1s 后又被扫
    this._removeFromWheel(event.pId, this.dev.get(event.pId)?.slot);
    this.dev.delete(event.pId);
    return accMap; // 继续向下游 emit
  }

  /**
   * 处理通用事件（上线/心跳/重上线）
   * @param {Map} accMap - 累加器映射
   * @param {DeviceEvent} event - 设备事件
   * @returns {Map} 更新后的累加器映射
   */
  _handleGeneralEvent(accMap, event) {
    const now = new Date();
    let session = accMap.get(event.pId);

    if (!session) {
      // ① 全新设备上线
      session = new DeviceSession(event.pId, now, now, true, new ObjectId().toString(), 'online');
    } else if (!session.isActive) {
      // ② 曾离线：看离线多久
      const offDuration = now.valueOf() - session.lastTime.valueOf();
      if (offDuration <= this.REONLINE_THRESHOLD) {
        // 2a ≤5 分钟 → reonline
        session.isActive = true;
        session.lastTime = now;
        session.eventType = 'reonline';
        // onlineTime 不变，sessionId 也不变
      } else {
        // 2b >5 分钟 → 全新上线
        session.onlineTime = now;
        session.lastTime = now;
        session.isActive = true;
        session.sessionId = new ObjectId().toString(); // 生成新的sessionId
        session.eventType = 'online';
      }
    } else {
      // ③ 仍在线：心跳
      session.lastTime = now;
      session.eventType = 'heartbeat';
    }
    this._refreshDevice(event.pId, now.valueOf());
    accMap.set(event.pId, session);
    // scan 方法要求必须返回新的状态对象（不可变性，避免直接修改 accMap；可预测性，确保状态变更可追溯；现场安全，避免并发修改导致的竞态条件）
    return new Map(accMap);
  }

  /**
   * 离线检测（1s 滴答）
   * @returns {Observable} 离线设备状态流
   */
  _processOffline() {
    return interval(1000).pipe(
      map(() => {
        const now = Date.now();
        const bucket = this.wheel[this.pointer];
        const offline = [];
        for (const pId of bucket) {
          const meta = this.dev.get(pId);
          if (now - meta.lastTime >= this.HEARTBEAT_TIMEOUT) {
            offline.push(
              new DeviceSession(pId, new Date(meta.lastTime), new Date(now), false, meta.sessionId || new ObjectId().toString(), 'offline')
            );
            this._removeFromWheel(pId, meta.slot);
            this.dev.delete(pId);
          }
        }
        this.pointer = (this.pointer + 1) % 60;
        return offline;
      }),
      mergeMap((arr) => arr)
    );
  }

  /**
   * 时间轮工具 - 刷新设备状态
   * @param {string} pId - 设备 ID
   * @param {number} nowMs - 当前时间戳
   */
  _refreshDevice(pId, nowMs) {
    const old = this.dev.get(pId);
    if (old) this.wheel[old.slot].delete(pId);
    const slot = (this.pointer + 60) % 60;
    this.wheel[slot].add(pId);
    // 保留原有的 sessionId，如果没有则生成新的
    const sessionId = old?.sessionId || new ObjectId().toString();
    this.dev.set(pId, { slot, lastTime: nowMs, sessionId });
  }

  /**
   * 从时间轮中移除设备
   * @param {string} pId - 设备 ID
   * @param {number} slot - 时间轮槽位
   */
  _removeFromWheel(pId, slot) {
    this.wheel[slot].delete(pId);
  }

  /**
   * 通知设备状态变化
   * @param {DeviceSession} s - 设备会话状态
   */
  _notify(s) {
    const emoji = { online: '🔵', offline: '🔴', reonline: '🟢' }[s.eventType] || '⚪';
    console.log(`${emoji} [${s.eventType}] 设备 ${s.pId}  ${s.isActive ? '活跃' : '离线'}`);
  }

  /**
   * 快照：异步全量写
   */
  _startSnapshotTimer() {
    const snap = () => {
      this._writeSnapshotAsync();
      this.snapTimer = setTimeout(snap, this.SNAP_INTERVAL);
    };
    snap();
  }

  /**
   * 异步写入快照
   */
  _writeSnapshotAsync() {
    const snap = {
      version: 1,
      timestamp: Date.now(),
      devices: Object.fromEntries(
        Array.from(this.dev.entries()).map(([pId, meta]) => [pId, {
          lastTime: meta.lastTime,
          sessionId: meta.sessionId
        }])
      ),
    };
    const tmp = this.snapshotPath + '.tmp';
    try {
      fs.writeFileSync(tmp, JSON.stringify(snap));
      fs.fsyncSync(fs.openSync(tmp, 'r+'));
      fs.renameSync(tmp, this.snapshotPath);
      this.lastSnapTime = snap.timestamp;
      console.log('[SNAP] 全量快照已写', this.snapshotPath);
    } catch (e) {
      console.error('[SNAP] 写快照失败', e.message);
    }
  }

  /**
   * 恢复：启动阻塞一次
   */
  _restoreSync() {
    if (!fs.existsSync(this.snapshotPath)) return;
    try {
      const raw = fs.readFileSync(this.snapshotPath, 'utf8');
      const snap = JSON.parse(raw);
      const age = Date.now() - snap.timestamp;
      if (age > this.MAX_AGE) {
        console.log('[RESTORE] 快照太老，丢弃', age, 'ms');
        return;
      }
      // 兼容旧版本快照格式（只包含lastTime）
      Object.entries(snap.devices).forEach(([pId, deviceData]) => {
        if (typeof deviceData === 'object' && deviceData.lastTime) {
          // 新版本格式：包含 lastTime 和 sessionId
        const adjusted = deviceData.lastTime + age; // 补上流逝时间
        this._refreshDevice(pId, adjusted);
        // 更新 sessionId（如果存在）
        const meta = this.dev.get(pId);
        if (meta && deviceData.sessionId) {
          meta.sessionId = deviceData.sessionId;
        }
      } else if (typeof deviceData === 'number') {
        // 旧版本格式：只有 lastTime
        const adjusted = deviceData + age;
        this._refreshDevice(pId, adjusted);
        }
      });
      this.lastSnapTime = snap.timestamp;
      console.log('[RESTORE] 已恢复', Object.keys(snap.devices).length, ' 台设备');
    } catch (e) {
      console.error('[RESTORE] 失败', e.message);
    }
  }
}

module.exports = { DeviceStatusTracker, DeviceEvent, DeviceSession };