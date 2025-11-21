import { Observable } from 'rxjs';
 
const observable = new Observable(function subscribe(subscriber) {
  // Keep track of the interval resource
  const intervalId = setInterval(() => {
    subscriber.next('hi');
  }, 1000);
 
  // Provide a way of canceling and disposing the interval resource
  return function unsubscribe() {
    console.log('[Observable] 取消订阅，清理定时器');
    clearInterval(intervalId);
  };
});

// Subscribe to the observable
const subscription = observable.subscribe({
  next: value => console.log(value),
  complete: () => console.log('complete')
});
setTimeout(() => subscription.unsubscribe(), 3000);
