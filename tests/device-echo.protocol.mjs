import {
  createDeviceRequest,
  createDeviceResponse,
  encodeMessage,
  decodeMessage,
  DEVICE_CALL_CAPABILITY,
} from '../packages/protocol/dist/index.js'

const req = createDeviceRequest({
  requestId: 'r1',
  deviceId: 'device-1',
  sessionId: 'device.echo',
  callId: 'r1',
  capability: DEVICE_CALL_CAPABILITY,
  method: 'echo',
  params: { text: 'hello' },
})
const wireReq = encodeMessage(req)
const backReq = decodeMessage(wireReq)
console.log('req type:', backReq.type, 'method:', backReq.payload.method, 'cap:', backReq.payload.capability)

const res = createDeviceResponse('r1', { text: 'hello' })
const backRes = decodeMessage(encodeMessage(res))
console.log('res type:', backRes.type, 'requestId:', backRes.payload.requestId, 'result:', JSON.stringify(backRes.payload.result))
