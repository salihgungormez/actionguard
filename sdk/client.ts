/** Client-only experimental wire prototype. It never executes contracts locally. */
export const API_VERSION = "actionguard.experimental/v1" as const;
export type Status = "committed" | "replayed" | "rejected" | "stale" | "aborted" | "exhausted" | "infrastructure" | "unknown" | "canceled";
export interface Result {
  status: Status; automatic_retry_eligible: boolean; code: string;
  admission_attempts: number; business_attempts: number;
  sqlstate?: string; constraint?: string; plan_digest?: string; fingerprint?: string;
}
export interface ExecuteRequest {plan_digest: string; fingerprint:string; request_key: string; inputs: Readonly<Record<string,string>>}
export type BindRequest = Omit<ExecuteRequest,"fingerprint">;
export interface BindingResponse {api_version:typeof API_VERSION;request_key:string;plan_digest:string;fingerprint:string}
export interface ReconcileRequest {request_key: string; fingerprint: string}
export interface WireResponse {api_version: typeof API_VERSION; request_key: string; result: Readonly<Result>}
export class ValidationError extends Error {constructor(message: string){super(message);this.name="ValidationError";}}
export class NotSentError extends Error {constructor(){super("request was canceled before transport dispatch");this.name="NotSentError";}}
export class TransportUncertainError extends Error {
  readonly requestKey: string;
  constructor(key: string){super("no authoritative response; retain request identity and reconcile explicitly");this.name="TransportUncertainError";this.requestKey=key;}
}
const encoder = new TextEncoder();
const MAX_REQUEST=256*1024,MAX_RESPONSE=64*1024;
const DIGEST=/^sha256:[0-9a-f]{64}$/;
const KEY=/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const NAME=/^[a-z][a-z0-9_]{0,63}$/;
const STATUSES: readonly string[]=["committed","replayed","rejected","stale","aborted","exhausted","infrastructure","unknown","canceled"];
function requireValue(ok: unknown,message: string): asserts ok {if(!ok)throw new ValidationError(message);}
function record(v: unknown): v is Record<string,unknown>{if(v===null||typeof v!=="object"||Array.isArray(v))return false;const p=Object.getPrototypeOf(v);return p===null||p===Object.prototype;}
function exact(v: Record<string,unknown>,allowed: readonly string[]){for(const k of Object.keys(v))requireValue(allowed.includes(k),"unsupported field");}
function validString(v:unknown,max:number): v is string {return typeof v==="string"&&encoder.encode(v).length<=max&&unicodeValid(v);}
function unicodeValid(v:string){for(let i=0;i<v.length;i++){const c=v.charCodeAt(i);if(c>=0xd800&&c<=0xdbff){const n=v.charCodeAt(++i);if(!(n>=0xdc00&&n<=0xdfff))return false;}else if(c>=0xdc00&&c<=0xdfff)return false;}return true;}
function requestKey(v: unknown): asserts v is string {requireValue(typeof v==="string"&&KEY.test(v),"invalid request key");}
export function executeRequest(value: unknown): Readonly<ExecuteRequest>{
 requireValue(record(value),"request object required");exact(value,["plan_digest","fingerprint","request_key","inputs"]);requestKey(value.request_key);
 requireValue(typeof value.plan_digest==="string"&&DIGEST.test(value.plan_digest),"invalid plan digest");requireValue(typeof value.fingerprint==="string"&&DIGEST.test(value.fingerprint),"pre-dispatch fingerprint required");requireValue(record(value.inputs),"string input map required");
 const keys=Object.keys(value.inputs);requireValue(keys.length<=64,"too many inputs");const inputs:Record<string,string>=Object.create(null);
 for(const k of keys){requireValue(NAME.test(k),"invalid parameter name");requireValue(validString(value.inputs[k],4096),"input must be a bounded Unicode string");inputs[k]=value.inputs[k] as string;}
 const out={plan_digest:value.plan_digest,fingerprint:value.fingerprint,request_key:value.request_key,inputs:Object.freeze(inputs)};requireValue(encoder.encode(JSON.stringify(out)).length<=MAX_REQUEST,"request too large");return Object.freeze(out);
}
export function bindRequest(value:unknown):Readonly<BindRequest>{
 requireValue(record(value),"request object required");exact(value,["plan_digest","request_key","inputs"]);
 // Share bounded input syntax validation; this placeholder is never transmitted.
 const v=executeRequest({...value,fingerprint:"sha256:"+"0".repeat(64)});
 return Object.freeze({plan_digest:v.plan_digest,request_key:v.request_key,inputs:v.inputs});
}
function bindingResponse(value:unknown,key:string,plan:string):Readonly<BindingResponse>{
 requireValue(record(value),"binding response required");exact(value,["api_version","request_key","plan_digest","fingerprint"]);
 requireValue(value.api_version===API_VERSION&&value.request_key===key&&value.plan_digest===plan,"binding response mismatch");requireValue(typeof value.fingerprint==="string"&&DIGEST.test(value.fingerprint),"invalid binding fingerprint");
 return Object.freeze({api_version:API_VERSION,request_key:key,plan_digest:plan,fingerprint:value.fingerprint});
}
export function reconcileRequest(value: unknown): Readonly<ReconcileRequest>{requireValue(record(value),"request object required");exact(value,["request_key","fingerprint"]);requestKey(value.request_key);requireValue(typeof value.fingerprint==="string"&&DIGEST.test(value.fingerprint),"invalid fingerprint");return Object.freeze({request_key:value.request_key,fingerprint:value.fingerprint});}

// A bounded parser rejects duplicate fields (including escaped aliases), lone
// surrogates, invalid numeric values, deep input and trailing data. JSON.parse
// alone would silently retain only the final duplicate property.
export function strictJSON(text:string):unknown {
 requireValue(encoder.encode(text).length<=MAX_RESPONSE,"response too large");let p=0,nodes=0;
 function ws(){while(p<text.length&&/[\x20\t\r\n]/.test(text.charAt(p)))p++;}
 function string():string {const begin=p;requireValue(text[p++]==='"',"string required");while(p<text.length){const c=text[p++];if(c==='"'){let s:unknown;try{s=JSON.parse(text.slice(begin,p));}catch{throw new ValidationError("invalid JSON string");}requireValue(typeof s==="string"&&unicodeValid(s),"invalid Unicode");return s;}if(c==='\\')p++;}throw new ValidationError("unterminated JSON string");}
 function value(depth:number):unknown {requireValue(depth<=16&&++nodes<=4096,"JSON complexity exceeded");ws();const c=text[p];
  if(c==='"')return string();
  if(c==='{'){p++;ws();const out:Record<string,unknown>=Object.create(null);const seen=new Set<string>();if(text[p]==='}'){p++;return out;}while(true){ws();const k=string();requireValue(!seen.has(k),"duplicate JSON field");seen.add(k);ws();requireValue(text[p++]===':',"missing colon");out[k]=value(depth+1);ws();const end=text[p++];if(end==='}')return out;requireValue(end===',',"missing comma");}}
  if(c==='['){p++;ws();const out:unknown[]=[];if(text[p]===']'){p++;return out;}while(true){out.push(value(depth+1));ws();const end=text[p++];if(end===']')return out;requireValue(end===',',"missing comma");}}
  for(const [word,v]of [["true",true],["false",false],["null",null]]as const){if(text.slice(p,p+word.length)===word){p+=word.length;return v;}}
  const m=/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/.exec(text.slice(p));requireValue(m,"invalid JSON value");p+=m[0].length;const num=Number(m[0]);requireValue(Number.isFinite(num),"nonfinite JSON number");return num;
 }
 const out=value(0);ws();requireValue(p===text.length,"trailing JSON data");return out;
}
export function wireResponse(value:unknown,key:string,operation:"execute"|"reconcile",binding:string,expectedFingerprint?:string):Readonly<WireResponse>{
 requireValue(record(value),"response object required");exact(value,["api_version","request_key","result"]);requireValue(value.api_version===API_VERSION,"unsupported API version");requireValue(value.request_key===key,"response identity mismatch");requireValue(record(value.result),"result object required");const r=value.result;
 exact(r,["status","automatic_retry_eligible","code","admission_attempts","business_attempts","sqlstate","constraint","plan_digest","fingerprint"]);
 requireValue(typeof r.status==="string"&&STATUSES.includes(r.status),"unsupported result status");requireValue(typeof r.automatic_retry_eligible==="boolean","retry flag required");requireValue(validString(r.code,128)&&/^[a-z][a-z0-9_]*$/.test(r.code),"invalid result code");
 for(const field of ["admission_attempts","business_attempts"]){const n=r[field];requireValue(typeof n==="number"&&Number.isSafeInteger(n)&&n>=0&&n<=20,"invalid attempt count");}
 if(r.sqlstate!==undefined)requireValue(typeof r.sqlstate==="string"&&/^[A-Z0-9]{5}$/.test(r.sqlstate),"invalid SQLSTATE");
 if(r.constraint!==undefined)requireValue(validString(r.constraint,128),"invalid constraint");
 for(const field of ["plan_digest","fingerprint"]){if(r[field]!==undefined)requireValue(typeof r[field]==="string"&&DIGEST.test(r[field] as string),"invalid result digest");}
 requireValue(!r.automatic_retry_eligible||(r.status==="aborted"&&(r.sqlstate==="40001"||r.sqlstate==="40P01")),"unsafe retry flag");
 if(operation==="execute"){
  requireValue(typeof expectedFingerprint==="string"&&DIGEST.test(expectedFingerprint),"pre-dispatch fingerprint required");if(r.fingerprint!==undefined)requireValue(r.fingerprint===expectedFingerprint,"fingerprint mismatch");
  if(r.plan_digest!==undefined)requireValue(r.plan_digest===binding,"plan mismatch");
  if(r.status==="committed"||r.status==="replayed")requireValue(r.plan_digest===binding&&typeof r.fingerprint==="string","acknowledgement lacks binding");
 }else{if(r.fingerprint!==undefined)requireValue(r.fingerprint===binding,"fingerprint mismatch");requireValue(r.status!=="committed","reconciliation cannot execute business work");if(r.status==="replayed")requireValue(r.fingerprint===binding,"receipt lacks binding");}
 return Object.freeze({api_version:API_VERSION,request_key:key,result:Object.freeze({...r}) as unknown as Readonly<Result>});
}
export interface ClientOptions {baseURL:string; bearerToken:string; allowInsecureLoopback?:boolean; timeoutMs?:number; fetch?:typeof fetch}
export class ActionGuardClient {
 readonly #base:string;readonly #token:string;readonly #timeout:number;readonly #fetch:typeof fetch;
 constructor(o:ClientOptions){const u=new URL(o.baseURL);requireValue(!u.username&&!u.password&&!u.search&&!u.hash&&u.pathname==="/","origin-only base URL required");const local=["localhost","127.0.0.1","[::1]"].includes(u.hostname);requireValue(u.protocol==="https:"||(u.protocol==="http:"&&local&&o.allowInsecureLoopback===true),"TLS required outside explicit loopback development");requireValue(typeof o.bearerToken==="string"&&/^[\x21-\x7e]{1,4096}$/.test(o.bearerToken),"invalid credential");const ms=o.timeoutMs??30000;requireValue(Number.isSafeInteger(ms)&&ms>=1&&ms<=120000,"invalid timeout");this.#base=u.origin;this.#token=o.bearerToken;this.#timeout=ms;this.#fetch=o.fetch??globalThis.fetch.bind(globalThis);}
 async bind(input:BindRequest,signal?:AbortSignal):Promise<Readonly<BindingResponse>>{const v=bindRequest(input);const raw=await this.#raw("bind",v,v.request_key,signal);try{return bindingResponse(raw,v.request_key,v.plan_digest);}catch{throw new TransportUncertainError(v.request_key);}}
 async execute(input:ExecuteRequest,signal?:AbortSignal):Promise<Readonly<WireResponse>>{const v=executeRequest(input);return this.#send("execute",v,v.request_key,v.plan_digest,signal,v.fingerprint);}
 async reconcile(input:ReconcileRequest,signal?:AbortSignal):Promise<Readonly<WireResponse>>{const v=reconcileRequest(input);return this.#send("reconcile",v,v.request_key,v.fingerprint,signal);}
 async #send(kind:"execute"|"reconcile",body:Readonly<ExecuteRequest>|Readonly<ReconcileRequest>,key:string,binding:string,signal?:AbortSignal,expectedFingerprint?:string):Promise<Readonly<WireResponse>>{
  const raw=await this.#raw(kind,body,key,signal);try{return wireResponse(raw,key,kind,binding,expectedFingerprint);}catch{throw new TransportUncertainError(key);}
 }
 async #raw(kind:"execute"|"reconcile"|"bind",body:Readonly<ExecuteRequest>|Readonly<ReconcileRequest>|Readonly<BindRequest>,key:string,signal?:AbortSignal):Promise<unknown>{
  if(signal?.aborted)throw new NotSentError();const controller=new AbortController();const onAbort=()=>controller.abort();signal?.addEventListener("abort",onAbort,{once:true});const timer=setTimeout(()=>controller.abort(),this.#timeout);
  try{
   const response=await this.#fetch(this.#base+"/experimental/v1/actions/"+kind,{method:"POST",redirect:"error",headers:{"authorization":"Bearer "+this.#token,"content-type":"application/json","accept":"application/json"},body:JSON.stringify({api_version:API_VERSION,...body}),signal:controller.signal});
   requireValue(response.ok,"non-authoritative HTTP response");requireValue(response.headers.get("content-type")?.split(';')[0]?.trim().toLowerCase()==="application/json","JSON response required");requireValue(response.body,"response body required");const reader=response.body.getReader();let size=0;const chunks:Uint8Array[]=[];
   try{while(true){const item=await reader.read();if(item.done)break;size+=item.value.byteLength;requireValue(size<=MAX_RESPONSE,"response too large");requireValue(chunks.length<4096,"too many response chunks");chunks.push(item.value);}}finally{if(size>MAX_RESPONSE){await reader.cancel();}reader.releaseLock();}
   const bytes=new Uint8Array(size);let offset=0;for(const chunk of chunks){bytes.set(chunk,offset);offset+=chunk.byteLength;}const text=new TextDecoder("utf-8",{fatal:true}).decode(bytes);return strictJSON(text);
  }catch{controller.abort();throw new TransportUncertainError(key);}finally{clearTimeout(timer);signal?.removeEventListener("abort",onAbort);}
 }
}
