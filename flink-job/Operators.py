#!/usr/bin/env python3
import json
import os
import math
from datetime import datetime
from flask import Flask, render_template, jsonify
import redis

app = Flask(__name__)
redis_client = redis.Redis(host='127.0.0.1', port=6379, db=0, decode_responses=True)

# Forbidden City Beijing: ~39.9165°N, ~116.4074°E
FORBIDDEN_CITY_LAT = 39.9165
FORBIDDEN_CITY_LON = 116.4074
WARNING_RADIUS_KM = 10
DISCARD_RADIUS_KM = 15
SPEED_LIMIT_KMH = 50


def haversine_distance(lat1, lon1, lat2, lon2):
    """Calculate distance between two points in km"""
    radius = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)
    a = math.sin(delta_phi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return radius * c


def check_area_violation(lat, lon):
    """Check if taxi is in warning or discard area around Forbidden City"""
    distance = haversine_distance(FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LON, lat, lon)
    if distance <= DISCARD_RADIUS_KM:
        return 'discard'
    elif distance <= WARNING_RADIUS_KM:
        return 'warning'
    return None


@app.route('/')
def index():
    return render_template('dashboard.html')


@app.route('/api/taxis')
def get_taxis():
    """Get all active taxis with their current state"""
    active_taxis = redis_client.smembers('taxi:active')
    taxis = []
    
    for taxi_id in active_taxis:
        taxi_key = f'taxi:{taxi_id}'
        taxi_data = redis_client.hgetall(taxi_key)
        
        if taxi_data:
            try:
                lat = float(taxi_data.get('last_latitude', 0))
                lon = float(taxi_data.get('last_longitude', 0))
                speed = float(taxi_data.get('latest_speed', 0))
                
                incident = None
                if speed > SPEED_LIMIT_KMH:
                    incident = f'Speeding: {speed:.1f} km/h (limit: {SPEED_LIMIT_KMH} km/h)'
                
                area_check = check_area_violation(lat, lon)
                if area_check == 'warning':
                    incident = (incident or '') + ' | Approaching Forbidden City (warning zone)'
                elif area_check == 'discard':
                    incident = (incident or '') + ' | Leaving Forbidden City (discard zone)'
                
                taxis.append({
                    'taxi_id': taxi_id,
                    'latitude': lat,
                    'longitude': lon,
                    'speed': float(taxi_data.get('latest_speed', 0)),
                    'average_speed': float(taxi_data.get('average_speed', 0)),
                    'distance_km': float(taxi_data.get('distance_km', 0)),
                    'timestamp': taxi_data.get('last_timestamp', ''),
                    'status': taxi_data.get('status', 'UNKNOWN'),
                    'incident': incident,
                })
            except (ValueError, TypeError):
                continue
    
    return jsonify(taxis)


@app.route('/api/stats')
def get_stats():
    """Get global statistics"""
    active_taxis = redis_client.smembers('taxi:active')
    total_taxis = len(redis_client.keys('taxi:*')) - 1  # -1 for taxi:active key
    
    total_distance = 0.0
    total_speed_sum = 0.0
    speed_count = 0
    incidents = []
    
    for taxi_id in active_taxis:
        taxi_key = f'taxi:{taxi_id}'
        taxi_data = redis_client.hgetall(taxi_key)
        
        try:
            distance = float(taxi_data.get('distance_km', 0))
            speed = float(taxi_data.get('latest_speed', 0))
            lat = float(taxi_data.get('last_latitude', 0))
            lon = float(taxi_data.get('last_longitude', 0))
            
            total_distance += distance
            total_speed_sum += speed
            speed_count += 1
            
            if speed > SPEED_LIMIT_KMH:
                incidents.append({
                    'type': 'SPEEDING',
                    'taxi_id': taxi_id,
                    'speed': speed,
                    'timestamp': taxi_data.get('last_timestamp', ''),
                })
            
            area_check = check_area_violation(lat, lon)
            if area_check == 'warning':
                incidents.append({
                    'type': 'AREA_WARNING',
                    'taxi_id': taxi_id,
                    'distance_from_center': haversine_distance(FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LON, lat, lon),
                    'timestamp': taxi_data.get('last_timestamp', ''),
                })
            elif area_check == 'discard':
                incidents.append({
                    'type': 'AREA_VIOLATION',
                    'taxi_id': taxi_id,
                    'distance_from_center': haversine_distance(FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LON, lat, lon),
                    'timestamp': taxi_data.get('last_timestamp', ''),
                })
        except (ValueError, TypeError):
            continue
    
    avg_speed = (total_speed_sum / speed_count) if speed_count > 0 else 0.0
    
    return jsonify({
        'active_taxis': len(active_taxis),
        'total_taxis': total_taxis,
        'total_distance_km': total_distance,
        'average_speed_kmh': avg_speed,
        'incidents': incidents,
        'forbidden_city': {
            'latitude': FORBIDDEN_CITY_LAT,
            'longitude': FORBIDDEN_CITY_LON,
            'warning_radius_km': WARNING_RADIUS_KM,
            'discard_radius_km': DISCARD_RADIUS_KM,
        }
    })


if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
