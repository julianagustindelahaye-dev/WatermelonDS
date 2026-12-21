package me.magnum.melonds.remote

import android.content.Context
import android.hardware.display.DisplayManager
import android.hardware.display.VirtualDisplay
import android.media.MediaCodec
import android.media.MediaCodecInfo
import android.media.MediaFormat
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import android.util.Log
import android.view.Display
import android.view.InputDevice
import android.view.MotionEvent
import android.view.Surface
import android.view.View
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.SocketAddress
import kotlin.concurrent.thread

/**
 * Transmite la pantalla "externa" del emulador (la inferior) a otro equipo Android por UDP y
 * recibe sus toques. Mismo protocolo que el parche de Azahar (ver PROTOCOL.md).
 *
 * Idea: se crea una pantalla virtual cuya Surface es la entrada de un codificador H.264.
 * El emulador cree que hay una pantalla externa conectada y dibuja ahí con su
 * ExternalPresentation de siempre. Los toques que llegan por UDP se entregan a esa misma
 * ventana desde adentro de la app (dispatchTouchEvent), sin permisos especiales.
 */
object RemoteScreenStreamer {
    const val PORT = 5001
    const val WIDTH = 800
    const val HEIGHT = 600
    private const val BITRATE = 5_000_000
    private const val FPS = 60
    private const val MAX_PAYLOAD = 1200
    private const val HEADER = 9
    private const val MAX_FRAGS = 200
    private const val CLIENT_TIMEOUT_NS = 3_000_000_000L
    private const val TAG = "RemoteScreenStreamer"

    /** Bits del mensaje de botones: A B X Y L R START SELECT UP DOWN LEFT RIGHT (ZL/ZR no existen en DS). */
    private val BUTTON_INPUTS = arrayOf(
        me.magnum.melonds.domain.model.Input.A, me.magnum.melonds.domain.model.Input.B,
        me.magnum.melonds.domain.model.Input.X, me.magnum.melonds.domain.model.Input.Y,
        me.magnum.melonds.domain.model.Input.L, me.magnum.melonds.domain.model.Input.R,
        me.magnum.melonds.domain.model.Input.START, me.magnum.melonds.domain.model.Input.SELECT,
        me.magnum.melonds.domain.model.Input.UP, me.magnum.melonds.domain.model.Input.DOWN,
        me.magnum.melonds.domain.model.Input.LEFT, me.magnum.melonds.domain.model.Input.RIGHT
    )

    /** Pantalla virtual para que el selector de pantallas secundarias la use. */
    @Volatile
    var display: Display? = null
        private set

    /** La app indica qué vista recibe los toques (la ventana de la ExternalPresentation). */
    @Volatile
    var touchTarget: (() -> View?)? = null

    @Volatile private var running = false
    @Volatile private var client: SocketAddress? = null
    @Volatile private var lastSeen = 0L
    @Volatile private var framesOut = 0
    @Volatile private var touchesRx = 0
    @Volatile private var buttonMask = 0   // botones que el cliente tiene apretados

    private var codec: MediaCodec? = null
    private var inputSurface: Surface? = null
    private var virtualDisplay: VirtualDisplay? = null
    private var socket: DatagramSocket? = null
    private val threads = mutableListOf<Thread>()
    private val mainHandler = Handler(Looper.getMainLooper())

    // Estado del toque: solo se toca desde el hilo principal
    private var touching = false
    private var downTime = 0L
    private var lastX = 0f
    private var lastY = 0f

    private fun createCodec(cbr: Boolean): MediaCodec {
        val fmt = MediaFormat.createVideoFormat(MediaFormat.MIMETYPE_VIDEO_AVC, WIDTH, HEIGHT)
        fmt.setInteger(MediaFormat.KEY_COLOR_FORMAT, MediaCodecInfo.CodecCapabilities.COLOR_FormatSurface)
        fmt.setInteger(MediaFormat.KEY_BIT_RATE, BITRATE)
        fmt.setInteger(MediaFormat.KEY_FRAME_RATE, FPS)
        fmt.setInteger(MediaFormat.KEY_I_FRAME_INTERVAL, 2)
        fmt.setInteger(MediaFormat.KEY_PROFILE, MediaCodecInfo.CodecProfileLevel.AVCProfileBaseline)
        fmt.setInteger(MediaFormat.KEY_PRIORITY, 0)
        fmt.setInteger("prepend-sps-pps-to-idr-frames", 1)
        if (Build.VERSION.SDK_INT >= 29) fmt.setInteger(MediaFormat.KEY_MAX_B_FRAMES, 0)
        if (Build.VERSION.SDK_INT >= 30) fmt.setInteger(MediaFormat.KEY_LOW_LATENCY, 1)
        if (cbr) {
            fmt.setInteger(MediaFormat.KEY_BITRATE_MODE, MediaCodecInfo.EncoderCapabilities.BITRATE_MODE_CBR)
        }
        val c = MediaCodec.createEncoderByType(MediaFormat.MIMETYPE_VIDEO_AVC)
        try {
            c.configure(fmt, null, null, MediaCodec.CONFIGURE_FLAG_ENCODE)
        } catch (e: Exception) {
            c.release()
            throw e
        }
        return c
    }

    @Synchronized
    fun start(context: Context) {
        if (running) return
        running = true
        try {
            val c = try { createCodec(true) } catch (e: Exception) { createCodec(false) }
            val surface = c.createInputSurface()
            c.start()
            codec = c
            inputSurface = surface

            val dm = context.applicationContext.getSystemService(Context.DISPLAY_SERVICE) as DisplayManager
            val vd = dm.createVirtualDisplay(
                "DualScreenRemote", WIDTH, HEIGHT, 160, surface,
                DisplayManager.VIRTUAL_DISPLAY_FLAG_PRESENTATION
            )
            virtualDisplay = vd
            display = vd.display

            val sock = DatagramSocket(null)
            sock.reuseAddress = true
            sock.bind(InetSocketAddress(PORT))
            socket = sock

            threads.add(thread(name = "remote-rx", isDaemon = true) { rxLoop(sock) })
            threads.add(thread(name = "remote-tx", isDaemon = true) { txLoop(c, sock) })
            Log.d(TAG, "escuchando en UDP $PORT, ${WIDTH}x$HEIGHT")
        } catch (e: Exception) {
            Log.e(TAG, "no se pudo iniciar la transmisión", e)
            stop()
        }
    }

    @Synchronized
    fun stop() {
        running = false
        display = null
        applyButtons(0)
        try { socket?.close() } catch (_: Exception) {}
        threads.forEach { it.interrupt() }
        threads.forEach { try { it.join(300) } catch (_: Exception) {} }
        threads.clear()
        try { virtualDisplay?.release() } catch (_: Exception) {}
        try { codec?.stop() } catch (_: Exception) {}
        try { codec?.release() } catch (_: Exception) {}
        try { inputSurface?.release() } catch (_: Exception) {}
        virtualDisplay = null
        codec = null
        inputSurface = null
        socket = null
        client = null
        mainHandler.post { releaseTouch() }
    }

    private fun requestKeyFrame() {
        try {
            codec?.setParameters(Bundle().apply {
                putInt(MediaCodec.PARAMETER_KEY_REQUEST_SYNC_FRAME, 0)
            })
        } catch (_: Exception) {}
    }

    // ---- Toques: se entregan a la ventana de la pantalla externa, en el hilo principal ----

    private fun injectTouch(nx: Int, ny: Int, down: Boolean) {
        val x = nx * (WIDTH - 1) / 65535f
        val y = ny * (HEIGHT - 1) / 65535f
        mainHandler.post {
            val view = touchTarget?.invoke() ?: return@post
            val now = SystemClock.uptimeMillis()
            val action = when {
                down && !touching -> { touching = true; downTime = now; MotionEvent.ACTION_DOWN }
                down -> MotionEvent.ACTION_MOVE
                touching -> { touching = false; MotionEvent.ACTION_UP }
                else -> return@post
            }
            if (down) { lastX = x; lastY = y }
            val ev = MotionEvent.obtain(downTime, now, action, if (down) x else lastX, if (down) y else lastY, 0)
            ev.source = InputDevice.SOURCE_TOUCHSCREEN
            try { view.dispatchTouchEvent(ev) } finally { ev.recycle() }
        }
    }

    private fun releaseTouch() {
        if (!touching) return
        touching = false
        val view = touchTarget?.invoke() ?: return
        val ev = MotionEvent.obtain(downTime, SystemClock.uptimeMillis(), MotionEvent.ACTION_CANCEL, lastX, lastY, 0)
        ev.source = InputDevice.SOURCE_TOUCHSCREEN
        try { view.dispatchTouchEvent(ev) } finally { ev.recycle() }
    }

    /** Aplica el estado de botones del cliente; solo manda al emulador los que cambiaron. */
    @Synchronized
    private fun applyButtons(newMask: Int) {
        val changed = newMask xor buttonMask
        if (changed == 0) return
        for (i in BUTTON_INPUTS.indices) {
            if (((changed shr i) and 1) != 0) {
                val pressed = ((newMask shr i) and 1) != 0
                if (pressed) me.magnum.melonds.MelonEmulator.onInputDown(BUTTON_INPUTS[i])
                else me.magnum.melonds.MelonEmulator.onInputUp(BUTTON_INPUTS[i])
            }
        }
        buttonMask = newMask
    }

    private fun sendStatus(s: DatagramSocket, to: SocketAddress) {
        val b = ByteArray(9)
        b[0] = 0x80.toByte()
        val f = framesOut
        b[1] = (f ushr 24).toByte(); b[2] = (f ushr 16).toByte(); b[3] = (f ushr 8).toByte(); b[4] = f.toByte()
        val t = touchesRx
        b[5] = (t ushr 24).toByte(); b[6] = (t ushr 16).toByte(); b[7] = (t ushr 8).toByte(); b[8] = t.toByte()
        try { s.send(DatagramPacket(b, b.size, to)) } catch (_: Exception) {}
    }

    private fun rxLoop(s: DatagramSocket) {
        val buf = ByteArray(64)
        val p = DatagramPacket(buf, buf.size)
        var lastSeq = 0
        var haveSeq = false
        var lastBtnSeq = 0
        var haveBtnSeq = false

        while (running) {
            try {
                p.length = buf.size
                s.receive(p)
            } catch (e: Exception) {
                if (!running) break else continue
            }
            if (p.length < 1) continue

            val from = p.socketAddress
            if (client != from) {
                client = from
                haveSeq = false
                haveBtnSeq = false
                applyButtons(0)
                requestKeyFrame()
            }
            lastSeen = System.nanoTime()

            when (buf[0].toInt()) {
                1 -> sendStatus(s, from)
                3 -> requestKeyFrame()
                5 -> if (p.length >= 11) {
                    val bseq = ((buf[1].toInt() and 0xFF) shl 24) or ((buf[2].toInt() and 0xFF) shl 16) or
                        ((buf[3].toInt() and 0xFF) shl 8) or (buf[4].toInt() and 0xFF)
                    if (!(haveBtnSeq && (bseq - lastBtnSeq) <= 0)) {
                        haveBtnSeq = true
                        lastBtnSeq = bseq
                        var m = ((buf[5].toInt() and 0xFF) shl 8) or (buf[6].toInt() and 0xFF)
                        // La DS no tiene stick: el stick izquierdo hace de cruceta
                        val lx = buf[7].toInt()
                        val ly = buf[8].toInt()
                        if (lx < -64) m = m or (1 shl 10)   // LEFT
                        if (lx > 63) m = m or (1 shl 11)    // RIGHT
                        if (ly < -64) m = m or (1 shl 8)    // UP
                        if (ly > 63) m = m or (1 shl 9)     // DOWN
                        applyButtons(m)
                    }
                }
                4 -> if (p.length >= 7) {
                    val bseq = ((buf[1].toInt() and 0xFF) shl 24) or ((buf[2].toInt() and 0xFF) shl 16) or
                        ((buf[3].toInt() and 0xFF) shl 8) or (buf[4].toInt() and 0xFF)
                    if (!(haveBtnSeq && (bseq - lastBtnSeq) <= 0)) {
                        haveBtnSeq = true
                        lastBtnSeq = bseq
                        applyButtons(((buf[5].toInt() and 0xFF) shl 8) or (buf[6].toInt() and 0xFF))
                    }
                }
                2 -> if (p.length >= 10) {
                    val seq = ((buf[1].toInt() and 0xFF) shl 24) or ((buf[2].toInt() and 0xFF) shl 16) or
                        ((buf[3].toInt() and 0xFF) shl 8) or (buf[4].toInt() and 0xFF)
                    val stale = haveSeq && (seq - lastSeq) <= 0
                    if (!stale) {
                        touchesRx++
                        haveSeq = true
                        lastSeq = seq
                        val down = buf[5].toInt() != 0
                        val nx = ((buf[6].toInt() and 0xFF) shl 8) or (buf[7].toInt() and 0xFF)
                        val ny = ((buf[8].toInt() and 0xFF) shl 8) or (buf[9].toInt() and 0xFF)
                        injectTouch(nx, ny, down)
                    }
                }
            }
        }
    }

    private fun txLoop(c: MediaCodec, s: DatagramSocket) {
        val info = MediaCodec.BufferInfo()
        var csd: ByteArray? = null
        var frameId = 0
        val pkt = ByteArray(HEADER + MAX_PAYLOAD)
        val dp = DatagramPacket(pkt, pkt.size)

        while (running) {
            val i = try {
                c.dequeueOutputBuffer(info, 10_000)
            } catch (e: IllegalStateException) {
                break
            } catch (e: Exception) {
                if (!running) break else continue
            }

            if (client != null && System.nanoTime() - lastSeen > CLIENT_TIMEOUT_NS) {
                client = null
                applyButtons(0)   // el cliente se fue: soltamos sus botones
            }
            if (i < 0) continue

            val out = c.getOutputBuffer(i)
            if (out != null && info.size > 0) {
                if ((info.flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG) != 0) {
                    val b = ByteArray(info.size)
                    out.position(info.offset)
                    out.limit(info.offset + info.size)
                    out.get(b)
                    csd = b
                } else {
                    framesOut++
                    val dest = client
                    if (dest != null) {
                        val key = (info.flags and MediaCodec.BUFFER_FLAG_KEY_FRAME) != 0
                        val cfg = csd
                        val prefix = if (key && cfg != null) cfg.size else 0
                        val frame = ByteArray(prefix + info.size)
                        if (prefix > 0 && cfg != null) System.arraycopy(cfg, 0, frame, 0, prefix)
                        out.position(info.offset)
                        out.limit(info.offset + info.size)
                        out.get(frame, prefix, info.size)

                        val cnt = (frame.size + MAX_PAYLOAD - 1) / MAX_PAYLOAD
                        if (cnt in 1..MAX_FRAGS) {
                            val id = frameId++
                            for (k in 0 until cnt) {
                                val off = k * MAX_PAYLOAD
                                val len = minOf(MAX_PAYLOAD, frame.size - off)
                                pkt[0] = (id ushr 24).toByte()
                                pkt[1] = (id ushr 16).toByte()
                                pkt[2] = (id ushr 8).toByte()
                                pkt[3] = id.toByte()
                                pkt[4] = (k ushr 8).toByte()
                                pkt[5] = k.toByte()
                                pkt[6] = (cnt ushr 8).toByte()
                                pkt[7] = cnt.toByte()
                                pkt[8] = if (key) 1 else 0
                                System.arraycopy(frame, off, pkt, HEADER, len)
                                dp.setData(pkt, 0, HEADER + len)
                                dp.socketAddress = dest
                                try { s.send(dp) } catch (_: Exception) {}
                            }
                        } else {
                            requestKeyFrame()
                        }
                    }
                }
            }
            try { c.releaseOutputBuffer(i, false) } catch (_: Exception) {}
        }
    }
}
