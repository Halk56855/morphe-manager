package app.morphe.manager.util

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.withContext
import java.io.File
import java.io.RandomAccessFile
import java.net.HttpURLConnection
import java.net.URL

object FastApkDownloader {

    /**
     * يحمّل ملف APK باستخدام 8 اتصالات متوازية لتحقيق أقصى سرعة ممكنة
     */
    suspend fun downloadFast(
        apkUrl: String,
        destinationFile: File,
        threads: Int = 8,
        onProgress: (Float) -> Unit = {}
    ): Result<File> = withContext(Dispatchers.IO) {
        try {
            val url = URL(apkUrl)
            val connection = (url.openConnection() as HttpURLConnection).apply {
                requestMethod = "HEAD"
                setRequestProperty("User-Agent", "Mozilla/5.0")
                connectTimeout = 15_000
                readTimeout = 15_000
            }

            val totalSize = connection.contentLengthLong
            val acceptRanges = connection.getHeaderField("Accept-Ranges")
            connection.disconnect()

            // إذا كان الخادم لا يدعم تقسيم التحميل، نستخدم التحميل العادي السريع
            if (totalSize <= 0 || acceptRanges != "bytes") {
                return@withContext downloadSingleStream(apkUrl, destinationFile, onProgress)
            }

            if (destinationFile.exists()) destinationFile.delete()
            RandomAccessFile(destinationFile, "rw").use { it.setLength(totalSize) }

            val chunkSize = totalSize / threads
            var downloadedBytes = 0L
            val lock = Any()

            val jobs = (0 until threads).map { index ->
                val start = index * chunkSize
                val end = if (index == threads - 1) totalSize - 1 else (start + chunkSize - 1)

                async {
                    val partConn = (URL(apkUrl).openConnection() as HttpURLConnection).apply {
                        setRequestProperty("Range", "bytes=$start-$end")
                        setRequestProperty("User-Agent", "Mozilla/5.0")
                        connectTimeout = 15_000
                        readTimeout = 30_000
                    }

                    partConn.inputStream.use { input ->
                        RandomAccessFile(destinationFile, "rw").use { raf ->
                            raf.seek(start)
                            val buffer = ByteArray(64 * 1024) // 64KB buffer
                            var bytesRead: Int
                            while (input.read(buffer).also { bytesRead = it } != -1) {
                                raf.write(buffer, 0, bytesRead)
                                synchronized(lock) {
                                    downloadedBytes += bytesRead
                                    onProgress(downloadedBytes.toFloat() / totalSize.toFloat())
                                }
                            }
                        }
                    }
                    partConn.disconnect()
                }
            }

            jobs.awaitAll()
            Result.success(destinationFile)
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    private fun downloadSingleStream(
        apkUrl: String,
        destinationFile: File,
        onProgress: (Float) -> Unit
    ): Result<File> {
        return try {
            val conn = (URL(apkUrl).openConnection() as HttpURLConnection).apply {
                setRequestProperty("User-Agent", "Mozilla/5.0")
            }
            val total = conn.contentLengthLong
            var current = 0L
            conn.inputStream.use { input ->
                destinationFile.outputStream().use { output ->
                    val buffer = ByteArray(64 * 1024)
                    var read: Int
                    while (input.read(buffer).also { read = it } != -1) {
                        output.write(buffer, 0, read)
                        current += read
                        if (total > 0) onProgress(current.toFloat() / total.toFloat())
                    }
                }
            }
            Result.success(destinationFile)
        } catch (e: Exception) {
            Result.failure(e)
        }
    }
}
