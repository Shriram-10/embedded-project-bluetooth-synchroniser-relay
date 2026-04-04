package com.example.bluetoothcontrollerui

import android.Manifest
import android.annotation.SuppressLint
import android.app.Activity
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioPlaybackCaptureConfiguration
import android.media.AudioRecord
import android.media.projection.MediaProjection
import android.media.projection.MediaProjectionManager
import android.os.Build
import android.os.Bundle
import android.os.IBinder
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.annotation.RequiresApi
import androidx.compose.foundation.gestures.awaitEachGesture
import androidx.compose.foundation.gestures.awaitFirstDown
import androidx.compose.foundation.gestures.waitForUpOrCancellation
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import androidx.lifecycle.viewmodel.compose.viewModel
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import retrofit2.Retrofit
import retrofit2.converter.gson.GsonConverterFactory
import retrofit2.http.Body
import retrofit2.http.GET
import retrofit2.http.POST
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress

// ============================================================================
// 1. API & Data Models
// ============================================================================

const val PI_IP_ADDRESS = "10.66.184.33" // MATCH YOUR PI IP
const val BASE_URL = "http://$PI_IP_ADDRESS:5000/"

data class Speaker(
    val id: Int,
    val name: String,
    val mac: String,
    val active: Boolean,
    val valid: Boolean,
    val error_ms: Double,
    val offset_ms: Double,
    val locked: Boolean
)

data class ScannerDevice(
    val name: String,
    val mac: String
)

data class SyncStatus(
    val target_frames: Double = 0.0,
    val n: Int = 0,
    val speakers: List<Speaker> = emptyList(),
    val scanner: List<ScannerDevice> = emptyList()
)

data class CommandRequest(
    val action: String,
    val id: Int? = null,
    val value: Double? = null,
    val mac: String? = null,
    val name: String? = null
)

interface BlueAlsaApi {
    @GET("api/status")
    suspend fun getStatus(): SyncStatus

    @POST("api/command")
    suspend fun sendCommand(@Body command: CommandRequest)
}

val retrofit: Retrofit = Retrofit.Builder()
    .baseUrl(BASE_URL)
    .addConverterFactory(GsonConverterFactory.create())
    .build()

val api: BlueAlsaApi = retrofit.create(BlueAlsaApi::class.java)

// ============================================================================
// 2. TCP Internal Audio Streamer (Flawless Byte-Order Delivery)
// ============================================================================

class TcpAudioStreamer(private val targetIp: String, private val targetPort: Int = 9878) {
    var isStreaming = false
        private set

    private var audioRecord: AudioRecord? = null
    private var socket: java.net.Socket? = null
    private var outputStream: java.io.OutputStream? = null
    private var streamJob: Job? = null
    private var mediaProjection: MediaProjection? = null

    private val sampleRate = 48000
    private val channelConfig = AudioFormat.CHANNEL_IN_STEREO
    private val encodingFormat = AudioFormat.ENCODING_PCM_16BIT

    @RequiresApi(Build.VERSION_CODES.Q)
    @SuppressLint("MissingPermission")
    fun startStreaming(context: Context, resultCode: Int, data: Intent) {
        if (isStreaming) return

        try {
            val mpm = context.getSystemService(Context.MEDIA_PROJECTION_SERVICE) as MediaProjectionManager
            mediaProjection = mpm.getMediaProjection(resultCode, data)

            if (mediaProjection == null) return

            val audioFormat = AudioFormat.Builder()
                .setEncoding(encodingFormat)
                .setSampleRate(sampleRate)
                .setChannelMask(channelConfig)
                .build()

            val config = AudioPlaybackCaptureConfiguration.Builder(mediaProjection!!)
                .addMatchingUsage(AudioAttributes.USAGE_MEDIA)
                .addMatchingUsage(AudioAttributes.USAGE_GAME)
                .addMatchingUsage(AudioAttributes.USAGE_UNKNOWN)
                .build()

            val minBufferSize = AudioRecord.getMinBufferSize(sampleRate, channelConfig, encodingFormat)

            audioRecord = AudioRecord.Builder()
                .setAudioFormat(audioFormat)
                .setBufferSizeInBytes(minBufferSize * 4)
                .setAudioPlaybackCaptureConfig(config)
                .build()

            // Exactly 4096 bytes to perfectly match the C engine's MSG_WAITALL
            val chunkSize = 4096
            val buffer = ByteArray(chunkSize)

            audioRecord?.startRecording()
            isStreaming = true

            streamJob = kotlinx.coroutines.GlobalScope.launch(Dispatchers.IO) {
                try {
                    socket = java.net.Socket(targetIp, targetPort)
                    socket?.tcpNoDelay = true // Forces immediate transmission
                    outputStream = socket?.getOutputStream()

                    while (isStreaming) {
                        val readBytes = audioRecord?.read(buffer, 0, buffer.size) ?: 0

                        // FIX: Send whatever the OS gives us immediately.
                        // Do NOT restrict it to a specific chunk size.
                        if (readBytes > 0) {
                            outputStream?.write(buffer, 0, readBytes)
                        }
                    }
                } catch (e: Exception) {
                    e.printStackTrace()
                } finally {
                    stopStreaming()
                }
            }
        } catch (e: Exception) {
            e.printStackTrace()
            stopStreaming()
        }
    }

    fun stopStreaming() {
        isStreaming = false
        streamJob?.cancel()
        try { audioRecord?.stop(); audioRecord?.release() } catch (e: Exception) {}
        audioRecord = null
        mediaProjection?.stop()
        mediaProjection = null
        try { outputStream?.close() } catch (e: Exception) {}
        outputStream = null
        try { socket?.close() } catch (e: Exception) {}
        socket = null
    }
}

// ============================================================================
// 3. ViewModel (State Management & Polling)
// ============================================================================

class SyncViewModel : ViewModel() {
    private val _status = MutableStateFlow(SyncStatus())
    val status: StateFlow<SyncStatus> = _status.asStateFlow()

    private val _connectionError = MutableStateFlow(false)
    val connectionError: StateFlow<Boolean> = _connectionError.asStateFlow()

    val audioStreamer = TcpAudioStreamer(PI_IP_ADDRESS)
    private val _isBroadcasting = MutableStateFlow(false)
    val isBroadcasting: StateFlow<Boolean> = _isBroadcasting.asStateFlow()

    init {
        startPolling()
    }

    private fun startPolling() {
        viewModelScope.launch(Dispatchers.IO) {
            while (isActive) {
                try {
                    val newStatus = api.getStatus()
                    _status.value = newStatus
                    _connectionError.value = false
                } catch (e: Exception) {
                    _connectionError.value = true
                }
                delay(300)
            }
        }
    }

    fun sendCommand(action: String, id: Int? = null, value: Double? = null, mac: String? = null, name: String? = null) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                api.sendCommand(CommandRequest(action, id, value, mac, name))
            } catch (e: Exception) {}
        }
    }

    fun markBroadcastingActive() {
        _isBroadcasting.value = true
    }

    override fun onCleared() {
        super.onCleared()
        audioStreamer.stopStreaming()
    }

    // Pass the context so we can stop the service
    fun stopBroadcast(context: android.content.Context) {
        audioStreamer.stopStreaming()
        val serviceIntent = android.content.Intent(context, AudioCaptureService::class.java)
        context.stopService(serviceIntent)
        _isBroadcasting.value = false
    }
}

// ============================================================================
// 4. UI (Jetpack Compose)
// ============================================================================

class MainActivity : ComponentActivity() {

    private lateinit var viewModel: SyncViewModel

    // Handle the result from the screen capture permission dialog
    @RequiresApi(Build.VERSION_CODES.Q)
    private val mediaProjectionLauncher = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { result ->
        if (result.resultCode == Activity.RESULT_OK && result.data != null) {
            viewModel.audioStreamer.startStreaming(this, result.resultCode, result.data!!)
            viewModel.markBroadcastingActive()
        } else {
            Toast.makeText(this, "Internal Audio Capture Denied.", Toast.LENGTH_SHORT).show()
        }
    }

    // Standard Microphone permission (Required as a baseline for audio capture APIs)
    private val requestPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { isGranted: Boolean ->
        if (!isGranted) {
            Toast.makeText(this, "Audio permission required for UDP streaming.", Toast.LENGTH_LONG).show()
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        if (ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) != PackageManager.PERMISSION_GRANTED) {
            requestPermissionLauncher.launch(Manifest.permission.RECORD_AUDIO)
        }

        setContent {
            MaterialTheme(colorScheme = darkColorScheme()) {
                Surface(modifier = Modifier.fillMaxSize(), color = MaterialTheme.colorScheme.background) {
                    viewModel = viewModel()
                    SyncDashboard(viewModel) { triggerMediaProjection() }
                }
            }
        }
    }

    @RequiresApi(Build.VERSION_CODES.Q)
    private fun triggerMediaProjection() {
        // 1. Start the Foreground Service to appease Android Security
        val serviceIntent = Intent(this, AudioCaptureService::class.java)
        if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.O) {
            startForegroundService(serviceIntent)
        } else {
            startService(serviceIntent)
        }

        // 2. Launch the System Dialog
        val mediaProjectionManager = getSystemService(Context.MEDIA_PROJECTION_SERVICE) as MediaProjectionManager
        mediaProjectionLauncher.launch(mediaProjectionManager.createScreenCaptureIntent())
    }
}

@Composable
fun HoldableButton(
    text: String,
    onHoldTick: () -> Unit,
    modifier: Modifier = Modifier
) {
    val coroutineScope = rememberCoroutineScope()

    // Use Surface instead of Button to reliably hijack raw touch events
    Surface(
        modifier = modifier
            .pointerInput(Unit) {
                awaitEachGesture {
                    awaitFirstDown()
                    // 1. Fire immediately on the very first tap
                    onHoldTick()

                    val job = coroutineScope.launch {
                        delay(300) // 2. Wait 300ms to see if it's a hold or just a tap
                        while (isActive) {
                            onHoldTick() // 3. Rapid fire while held
                            delay(100)
                        }
                    }
                    waitForUpOrCancellation()
                    job.cancel()
                }
            },
        shape = MaterialTheme.shapes.small,
        color = MaterialTheme.colorScheme.primary,
        contentColor = MaterialTheme.colorScheme.onPrimary
    ) {
        Box(
            modifier = Modifier.padding(horizontal = 16.dp, vertical = 10.dp),
            contentAlignment = Alignment.Center
        ) {
            Text(text, fontWeight = FontWeight.Bold)
        }
    }
}

@Composable
fun SyncDashboard(viewModel: SyncViewModel, onRequestCapture: () -> Unit) {
    val status by viewModel.status.collectAsState()
    val error by viewModel.connectionError.collectAsState()
    val isBroadcasting by viewModel.isBroadcasting.collectAsState()
    val context = LocalContext.current

    Column(modifier = Modifier.fillMaxSize().padding(16.dp)) {
        // Header & Status
        Text(text = "BlueALSA Sync Engine", style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Bold)
        if (error) {
            Text(text = "Cannot connect to $PI_IP_ADDRESS:5000", color = Color.Red, modifier = Modifier.padding(top = 8.dp))
        } else {
            Text(text = "Connected • Target Depth: ${status.target_frames} fr", color = Color.Green, modifier = Modifier.padding(top = 8.dp))
        }

        Spacer(modifier = Modifier.height(16.dp))

        // UDP Internal Audio Broadcast Control
        Button(
            onClick = {
                if (isBroadcasting) {
                    // Pass the context right here to kill the Foreground Service
                    viewModel.stopBroadcast(context)
                } else {
                    if (ContextCompat.checkSelfPermission(context, Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED) {
                        onRequestCapture() // Triggers the System Dialog
                    } else {
                        Toast.makeText(context, "Audio permission denied.", Toast.LENGTH_SHORT).show()
                    }
                }
            },
            modifier = Modifier.fillMaxWidth(),
            colors = ButtonDefaults.buttonColors(
                containerColor = if (isBroadcasting) Color.Red else MaterialTheme.colorScheme.primary
            )
        ) {
            Text(if (isBroadcasting) "■ Stop Internal Audio" else "▶ Broadcast Internal Audio")
        }

        Spacer(modifier = Modifier.height(16.dp))

        // Global Controls
        Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceEvenly) {
            Button(onClick = { viewModel.sendCommand("CALIBRATE") }) {
                Text("Auto-Calibrate")
            }
            Button(onClick = { viewModel.sendCommand("SCAN") }) {
                Text("Scan BT")
            }
        }

        Spacer(modifier = Modifier.height(16.dp))
        Divider()
        Spacer(modifier = Modifier.height(16.dp))

        // Active Speakers List
        Text(text = "Active Speakers", style = MaterialTheme.typography.titleMedium)
        Spacer(modifier = Modifier.height(8.dp))

        LazyColumn(modifier = Modifier.weight(1f)) {
            items(status.speakers) { speaker ->
                SpeakerCard(speaker, viewModel)
                Spacer(modifier = Modifier.height(8.dp))
            }

            // Scanner Results
            if (status.scanner.isNotEmpty()) {
                item {
                    Spacer(modifier = Modifier.height(16.dp))
                    Divider()
                    Spacer(modifier = Modifier.height(16.dp))
                    Text(text = "Discovered Devices", style = MaterialTheme.typography.titleMedium)
                }
                items(status.scanner) { device ->
                    ScannerCard(device, viewModel)
                    Spacer(modifier = Modifier.height(8.dp))
                }
            }
        }
    }
}

@Composable
fun SpeakerCard(speaker: Speaker, viewModel: SyncViewModel) {
    Card(modifier = Modifier.fillMaxWidth()) {
        Column(modifier = Modifier.padding(16.dp)) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(text = speaker.name, fontWeight = FontWeight.Bold)
                Text(text = if (speaker.locked) "✓ Locked" else "Syncing...", color = if (speaker.locked) Color.Green else Color.Yellow)
            }
            Text(text = speaker.mac, style = MaterialTheme.typography.bodySmall, color = Color.Gray)

            Spacer(modifier = Modifier.height(8.dp))

            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(text = "Error: ${String.format("%.1f", speaker.error_ms)} ms")
                Text(text = "Offset: +${String.format("%.1f", speaker.offset_ms)} ms", color = Color.Cyan)
            }

            Spacer(modifier = Modifier.height(8.dp))

            // Volume Slider
            var sliderPosition by remember { mutableFloatStateOf(50f) }

            Row(verticalAlignment = Alignment.CenterVertically) {
                Text("Vol", modifier = Modifier.width(30.dp))
                Slider(
                    value = sliderPosition,
                    onValueChange = { sliderPosition = it },
                    onValueChangeFinished = {
                        viewModel.sendCommand("VOLUME", mac = speaker.mac, value = sliderPosition.toDouble())
                    },
                    valueRange = 0f..100f,
                    modifier = Modifier.weight(1f).padding(horizontal = 8.dp)
                )
            }

            Spacer(modifier = Modifier.height(8.dp))

            // Manual Nudge Controls
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.End) {
                HoldableButton(
                    text = "-1 ms",
                    onHoldTick = { viewModel.sendCommand("OFFSET", id = speaker.id, value = -1.0) },
                    modifier = Modifier.padding(end = 8.dp)
                )
                HoldableButton(
                    text = "+1 ms",
                    onHoldTick = { viewModel.sendCommand("OFFSET", id = speaker.id, value = 1.0) }
                )
            }
        }
    }
}

@Composable
fun ScannerCard(device: ScannerDevice, viewModel: SyncViewModel) {
    Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)) {
        Row(modifier = Modifier.padding(16.dp).fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
            Column {
                Text(text = device.name, fontWeight = FontWeight.Bold)
                Text(text = device.mac, style = MaterialTheme.typography.bodySmall)
            }
            Button(onClick = { viewModel.sendCommand("ADD", mac = device.mac, name = device.name) }) {
                Text("Add")
            }
        }
    }
}