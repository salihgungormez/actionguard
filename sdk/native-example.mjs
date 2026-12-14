// Runnable credit + appointment example. Provision/register source and obtain
// allowed plan digests from the experimental Go host; credentials stay in env.
import assert from 'node:assert/strict';
import {ActionGuardClient} from './client.ts';
const base=process.env.AG_CORE_HTTP_URL, token=process.env.AG_CORE_TOKEN;
const credit=process.env.AG_CORE_CREDIT_PLAN,appointment=process.env.AG_CORE_APPOINTMENT_PLAN;
if(!base||!token||!credit||!appointment)throw new Error('AG_CORE_HTTP_URL/TOKEN/CREDIT_PLAN/APPOINTMENT_PLAN required');
const suffix=process.env.AG_EXAMPLE_RUN_ID??'';if(suffix&&!/^[a-f0-9]{12}$/.test(suffix))throw new Error('invalid demo run identity');const key=n=>suffix?`${n}_${suffix}`:n;const artist=key('artist');
const c=new ActionGuardClient({baseURL:base,bearerToken:token,allowInsecureLoopback:true});
const creditInput={plan_digest:credit,request_key:key('credit'),inputs:{account:'a',amount:'1'}};
const bound=await c.bind(creditInput);const debit=await c.execute({...creditInput,fingerprint:bound.fingerprint});assert.equal(debit.result.status,'committed');
const replay=await c.execute({...creditInput,fingerprint:bound.fingerprint});assert.equal(replay.result.status,'replayed');
const observed=await c.reconcile({request_key:key('credit'),fingerprint:bound.fingerprint});assert.equal(observed.result.status,'replayed');
const book={plan_digest:appointment,request_key:key('appointment'),inputs:{artist,start:'2026-12-12T12:00:00Z',end:'2026-12-12T13:00:00Z'}};
const ab=await c.bind(book);const reservation=await c.execute({...book,fingerprint:ab.fingerprint});assert.equal(reservation.result.status,'committed');
const equivalent={...book,inputs:{artist,start:'2026-12-12T15:00:00+03:00',end:'2026-12-12T16:00:00+03:00'}};const alias=await c.bind(equivalent);assert.equal(alias.fingerprint,ab.fingerprint);
console.log(JSON.stringify({credit:debit,replay,observed,appointment:reservation,equivalent_binding:alias}));
