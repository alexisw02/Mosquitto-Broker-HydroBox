#!/usr/bin/env python3
import cv2
from picamera2 import Picamera2
from flask import Flask, Response

app = Flask(__name__)

# Inicializar la cámara
picam2 = Picamera2()
config = picam2.create_video_configuration(main={"size": (640, 480)})
picam2.configure(config)
picam2.start()

def generate_frames():
    while True:
        # Capturamos un frame desde la Picamera2
        frame = picam2.capture_array()
        # OpenCV trabaja en BGR, pero para JPG da igual
        ret, buffer = cv2.imencode('.jpg', frame)
        if not ret:
            continue

        frame_bytes = buffer.tobytes()

        # MJPEG: multiparte con boundary "frame"
        yield (
            b'--frame\r\n'
            b'Content-Type: image/jpeg\r\n\r\n' + frame_bytes + b'\r\n'
        )

@app.route('/stream.mjpg')
def stream():
    return Response(
        generate_frames(),
        mimetype='multipart/x-mixed-replace; boundary=frame'
    )

if __name__ == '__main__':
    # Escuchar en todas las interfaces, puerto 8000
    app.run(host='0.0.0.0', port=8000, debug=False, threaded=True)
