import { Subject } from 'rxjs';
import { mergeMap, windowTime, reduce, tap, finalize } from 'rxjs/operators';

const rate$ = new Subject();

const windowed$ = rate$.pipe(
    windowTime(1 * 60 * 1000),
    mergeMap((innerWindow$, idx) => {
        console.log(`new window #${idx} (observable):`, innerWindow$);
        return innerWindow$.pipe(
            tap(v => console.log(`window #${idx} emit:`, v)),
            reduce((acc, { pId, rate }) => {
                const prev = acc[pId] || { up: 0, down: 0 };
                acc[pId] = {
                    up: Math.max(prev.up || 0, rate.up),
                    down: Math.max(prev.down || 0, rate.down)
                };
                return acc;
            }, {}),
            finalize(() => console.log(`window #${idx} closed`))
        );
    })
);

windowed$.subscribe(windowRate => {
    console.log('Window Rate:', windowRate);
});

setInterval(() => {
    rate$.next({ pId: 1, rate: { up: Math.floor(Math.random() * 500), down: Math.floor(Math.random() * 500) } });
    rate$.next({ pId: 2, rate: { up: Math.floor(Math.random() * 500), down: Math.floor(Math.random() * 500) } });
}, 1000);

