import { interval, take, share } from 'rxjs';

// // 没有 share - 执行两次
// const observable1 = interval(1000).pipe(take(5));
// observable1.subscribe(x => console.log('A:', x)); // 开始执行
// observable1.subscribe(x => console.log('B:', x)); // 再次开始执行

// 有 share - 只执行一次  
const observable2 = interval(1000).pipe(
  take(5),
  share()
);
observable2.subscribe(x => console.log('C:', x)); // 开始执行
setTimeout(() => {
  observable2.subscribe(x => console.log('D:', x)); // 共享执行结果
}, 2500);
