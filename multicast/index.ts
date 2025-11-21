/******************************************************************
 * 2. Subject —— 多播（hot） Subject “永远热”的广播器，数据生产与订阅无关；
 ******************************************************************/
import { Subject } from 'rxjs';

const subject = new Subject<number>();

// 先注册两个观察者
subject.subscribe(v => console.log('观察者X收到', v));
subject.subscribe(v => console.log('观察者Y收到', v));

// 再开始生产数据
let tick = 0;
const id = setInterval(() => subject.next(++tick), 1000);

// 3s 后迟到者Z加入
setTimeout(() =>
  subject.subscribe(v => console.log('迟到者Z收到', v)),
3000);

/* 控制台节奏：
   1s: 观察者X收到 1
       观察者Y收到 1
   2s: 观察者X收到 2
       观察者Y收到 2
   3s: 观察者X收到 3
       观察者Y收到 3
       迟到者Z收到 3   <-- 从订阅那一刻起开始收，之前丢失
*/