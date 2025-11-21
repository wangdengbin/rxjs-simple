import { Observable } from 'rxjs';
import { share } from 'rxjs/operators';
/******************************************************************
 * 3. “懒启动 + 多播 + 自动停”的“按需热”需求，一行 share() 即可。
  只要“一次订阅、共享给多人” → 用 share(options)
  还要“缓存最近 N 个值给后来者” → 用 shareReplay({ bufferSize, refCount: true })
  需要“一开始先发一个默认值” → 用 share({ connector: () => new BehaviorSubject(seed) })
 ******************************************************************/

/* 1. 冷流：每次订阅都会重新执行工厂函数 */
const cold$ = new Observable<number>(subscriber => {
  console.log('[冷流] 工厂函数执行 → 开始生产');
  let count = 0;
  const id = setInterval(() => subscriber.next(++count), 1000);

  // 清理函数：无人订阅时自动停掉定时器
  return () => {
    console.log('[冷流] 无人订阅，清理定时器');
    clearInterval(id);
  };
});

/* 2. 用 share() 变成“按需热”的共享流 */
const hot$ = cold$.pipe(share());   // ← 关键只有这一行

/* 3. 消费者陆续加入 */
const sub1 = hot$.subscribe(v => console.log('观察者X拿到', v));
setTimeout(() => {
  const sub2 = hot$.subscribe(v => console.log('观察者Y拿到', v));
  /* 4. 再过 5 秒全部退订，验证自动清理 */
  setTimeout(() => {
    console.log('[外部] 全部退订');
    sub1.unsubscribe();
    sub2.unsubscribe();

    // 5s 后再次订阅，验证“懒启动”
    setTimeout(() => {
      const sub3 = hot$.subscribe(v => console.log('观察者Z拿到', v));
      setTimeout(() => {
        console.log('[外部] 观察者Z退订');
        sub3.unsubscribe();
      }, 3000);
    }, 5000);
  }, 5000);
}, 2500);