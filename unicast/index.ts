/******************************************************************
 * 1. 原生 Observable —— 单播（cold）
 ******************************************************************/
import { Observable } from 'rxjs';

const cold$ = new Observable<number>(subscriber => {
  console.log('[Observable] 新的订阅开始');
  let count = 0;
  const id = setInterval(() => subscriber.next(++count), 1000);

  // 清理逻辑
  return () => {
    console.log('[Observable] 订阅结束，清理定时器');
    clearInterval(id);
  };
});

// 两个消费者
cold$.subscribe(v => console.log('消费者A收到', v));
setTimeout(() => cold$.subscribe(v => console.log('消费者B收到', v)), 2500);

/* 控制台节奏（自己跑一遍印象更深）：
   1s: 消费者A收到 1
   2s: 消费者A收到 2
   2.5s: 新的订阅开始（B开始独立流）
   3s: 消费者A收到 3
   3s: 消费者B收到 1   <-- 各自独立执行，互不影响
*/