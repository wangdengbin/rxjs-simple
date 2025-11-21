import { Observable } from 'rxjs';

// 没有返回清理函数的 Observable
const observable = new Observable(function subscribe(subscriber) {
  // 创建定时器
  const intervalId = setInterval(() => {
    subscriber.next('hi');
  }, 1000);

  // 注意：这里没有返回清理函数
  // 没有 return function unsubscribe() { ... }
});

// 订阅 Observable
const subscription = observable.subscribe({
  next: value => console.log(value),
  complete: () => console.log('complete'),
  error: err => console.error('error:', err)
});

// 3秒后取消订阅
setTimeout(() => {
  console.log('调用 unsubscribe()');
  subscription.unsubscribe();
  console.log('取消订阅完成，但定时器可能还在运行');
}, 3000);

// 额外检查：5秒后看看定时器是否还在运行
setTimeout(() => {
  console.log('5秒后：程序仍在运行，定时器可能还在后台执行');
}, 5000);