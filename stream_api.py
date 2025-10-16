import os
import csv
import time
import json
from datetime import datetime
from flask import Flask, jsonify, Response, render_template, url_for, request
import pandas as pd
import yaml

app = Flask(__name__, static_folder='static')

def get_today_csv_path():
    return os.path.join('data', f'data_{datetime.now().strftime("%Y-%m-%d")}.csv')

# New API endpoint for custom time frame count
@app.route('/api/timeframe-count', methods=['GET'])
def timeframe_count():
    csv_path = get_today_csv_path()
    start = request.args.get('start')  # format: HH:MM
    end = request.args.get('end')      # format: HH:MM
    if not (start and end):
        return jsonify({'count': 0, 'start': start, 'end': end, 'error': 'Missing start or end time'})
    if not os.path.exists(csv_path):
        return jsonify({'count': 0, 'start': start, 'end': end, 'error': 'No data file'})
    try:
        df = pd.read_csv(csv_path)
        if 'Zone_In_Timestamp' not in df.columns:
            return jsonify({'count': 0, 'start': start, 'end': end, 'error': 'No Zone_In_Timestamp column'})
        now = datetime.now()
        date_str = now.strftime('%Y-%m-%d')
        start_dt = pd.to_datetime(f'{date_str} {start}', errors='coerce')
        print(f"Start datetime: {start_dt}")
        end_dt = pd.to_datetime(f'{date_str} {end}', errors='coerce')
        print(f"End datetime: {end_dt}")
        if pd.isnull(start_dt) or pd.isnull(end_dt):
            return jsonify({'count': 0, 'start': start, 'end': end, 'error': 'Invalid time format'})
        df['Zone_In_Timestamp'] = pd.to_datetime(df['Zone_In_Timestamp'], errors='coerce')
        mask = (df['Zone_In_Timestamp'] >= start_dt) & (df['Zone_In_Timestamp'] < end_dt)
        count = df[mask].shape[0]
        print(f"Found {count} entries between {start_dt} and {end_dt}")
        return jsonify({'count': int(count), 'start': start, 'end': end, 'error': None})
    except Exception as e:
        print(f"Error in timeframe_count: {e}")
        return jsonify({'count': 0, 'start': start, 'end': end, 'error': str(e)})

# New API endpoint for last 10 minutes count
@app.route('/api/last-hour-count', methods=['GET'])
def last_hour_count():
    csv_path = get_today_csv_path()
    if not os.path.exists(csv_path):
        return jsonify({'count': 0, 'hour': None})
    try:
        df = pd.read_csv(csv_path)
        if 'Zone_In_Timestamp' not in df.columns:
            return jsonify({'count': 0, 'hour': None})
        
        now = datetime.now()
        # Get the last 10 minutes (e.g., if it's 14:30, get 14:20-14:30)
        last_10min_start = now - pd.Timedelta(minutes=10)
        last_10min_end = now
        
        print(f"Last 10 minutes range: {last_10min_start} to {last_10min_end}")
        
        # Parse timestamps and filter
        df['Zone_In_Timestamp'] = pd.to_datetime(df['Zone_In_Timestamp'], errors='coerce')
        # Remove rows with invalid timestamps
        df = df.dropna(subset=['Zone_In_Timestamp'])
        
        # Filter for last 10 minutes
        mask = (df['Zone_In_Timestamp'] >= last_10min_start) & (df['Zone_In_Timestamp'] <= last_10min_end)
        filtered_df = df[mask]
        count = len(filtered_df)
        
        print(f"Found {count} entries in last 10 minutes")
        print(f"Total entries in CSV: {len(df)}")
        
        return jsonify({
            'count': int(count),
            'hour': f"{last_10min_start.strftime('%H:%M')} - {last_10min_end.strftime('%H:%M')}"
        })
    except Exception as e:
        print(f"Error in last_hour_count: {e}")
        return jsonify({'count': 0, 'hour': None})

# Global variable to store the current count
count_person = 0
last_processed_row = 0
data_file = os.path.join('data', f'data_{datetime.now().strftime("%Y-%m-%d")}.csv')

def get_counter_state():
    """Read the current counter state from YAML file"""
    try:
        counter_state_file = os.path.join('data', 'counter_state.yaml')
        if os.path.exists(counter_state_file):
            with open(counter_state_file, 'r') as f:
                state_data = yaml.safe_load(f)
                if state_data and 'counters' in state_data and 'person' in state_data['counters']:
                    return state_data['counters']['person']
    except Exception as e:
        print(f"Error reading counter state: {e}")
    return 0

def count_csv_rows():
    """Count the number of rows in the CSV file (excluding header)"""
    if not os.path.exists(data_file):
        return 0
    
    with open(data_file, 'r') as f:
        return sum(1 for _ in f) - 1  # Subtract 1 for header

def read_new_entries():
    """Read new entries from the CSV file and update count"""
    global count_person, last_processed_row
    
    # If file doesn't exist yet, return current count
    if not os.path.exists(data_file):
        return count_person
    
    # Get current row count
    current_row_count = count_csv_rows()
    
    # If no new entries, return current count
    if current_row_count <= last_processed_row:
        return count_person
    
    # Read only new entries
    try:
        df = pd.read_csv(data_file, skiprows=range(1, last_processed_row + 1))
        new_entries = len(df)
        last_processed_row = current_row_count
        count_person += new_entries
        print(f"Found {new_entries} new entries. Total count now: {count_person}")
        return count_person
    except Exception as e:
        print(f"Error reading CSV file: {e}")
        return count_person

@app.route('/api/person-count', methods=['GET'])
def get_person_count():
    """API endpoint to get the current person count"""
    global count_person
    count = read_new_entries()
    return jsonify({
        'count': count,
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    })

@app.route('/api/stream', methods=['GET'])
def stream():
    """Stream API that sends count updates"""
    def generate():
        global count_person
        last_count = count_person
        while True:
            current_count = read_new_entries()
            if current_count != last_count:
                data = {
                    'count': current_count,
                    'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                }
                yield f"data: {json.dumps(data)}\n\n"
                last_count = current_count
            time.sleep(1)  # Check every second
    
    return Response(generate(), mimetype="text/event-stream")

@app.route('/api/chart-data', methods=['GET'])
def chart_data():
    """API endpoint to get chart data for all available data with 10-minute intervals"""
    csv_path = get_today_csv_path()
    if not os.path.exists(csv_path):
        return jsonify({'success': False, 'error': 'No data file available', 'data': []})
    
    try:
        df = pd.read_csv(csv_path)
        if 'Zone_In_Timestamp' not in df.columns:
            return jsonify({'success': False, 'error': 'No Zone_In_Timestamp column', 'data': []})
        
        # Parse timestamps
        df['Zone_In_Timestamp'] = pd.to_datetime(df['Zone_In_Timestamp'], errors='coerce')
        df = df.dropna(subset=['Zone_In_Timestamp'])
        
        if len(df) == 0:
            return jsonify({'success': False, 'error': 'No valid data found', 'data': []})
        
        # Get the time range of all data
        min_time = df['Zone_In_Timestamp'].min()
        max_time = df['Zone_In_Timestamp'].max()
        now = datetime.now()
        
        # Use the actual data range, but limit to reasonable intervals
        time_range = max_time - min_time
        
        # Determine interval size based on data range
        if time_range <= pd.Timedelta(hours=1):
            # Less than 1 hour: use 1-minute intervals
            interval_minutes = 1
        elif time_range <= pd.Timedelta(hours=6):
            # 1-6 hours: use 5-minute intervals
            interval_minutes = 5
        elif time_range <= pd.Timedelta(days=1):
            # 1 day: use 10-minute intervals
            interval_minutes = 10
        else:
            # More than 1 day: use 30-minute intervals
            interval_minutes = 30
        
        # Create intervals covering the entire data range
        intervals = []
        current_time = min_time.replace(second=0, microsecond=0)
        
        while current_time <= max_time:
            interval_end = current_time + pd.Timedelta(minutes=interval_minutes)
            
            # Count entries in this interval
            mask = (df['Zone_In_Timestamp'] >= current_time) & (df['Zone_In_Timestamp'] < interval_end)
            count = df[mask].shape[0]
            
            # Calculate rolling average (average of current and previous intervals)
            if len(intervals) == 0:
                average = count
            else:
                # Use last 5 intervals for rolling average
                prev_intervals = intervals[-min(5, len(intervals)):]
                prev_counts = [interval['count'] for interval in prev_intervals]
                average = sum(prev_counts + [count]) / len(prev_counts + [count])
            
            intervals.append({
                'timestamp': current_time.isoformat(),
                'count': int(count),
                'average': round(average, 1)
            })
            
            current_time = interval_end
        
        # Limit to reasonable number of data points for performance (max 100 points)
        if len(intervals) > 100:
            # Sample every nth interval to get ~100 points
            step = len(intervals) // 100
            intervals = intervals[::max(1, step)]
        
        return jsonify({
            'success': True,
            'data': intervals,
            'time_range': {
                'start': min_time.isoformat(),
                'end': max_time.isoformat()
            },
            'interval_minutes': interval_minutes,
            'total_entries': len(df)
        })
        
    except Exception as e:
        print(f"Error in chart_data: {e}")
        return jsonify({'success': False, 'error': str(e), 'data': []})

@app.route('/', methods=['GET'])
def index():
    """Simple HTML page with live counter"""
    return render_template('index.html')

if __name__ == '__main__':
    # Initialize count with the number of rows in today's file
    count_person = count_csv_rows()
    last_processed_row = count_person
    
    print(f"Starting API server. Initial person count: {count_person}")
    app.run(host='0.0.0.0', port=5000, debug=True)
