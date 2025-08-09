from flask import Flask, jsonify
import pandas as pd
import os

app = Flask(__name__)

DATA_FOLDER = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data', 'api_files'))

@app.route('/api/all', methods=['GET'])
def get_all_csvs():
    print(" /api/all route hit")  
    data = {}
    
    if not os.path.exists(DATA_FOLDER):
        return jsonify({'error': f'Directory not found: {DATA_FOLDER}'}), 404

    for file in os.listdir(DATA_FOLDER):
        if file.endswith('.csv'):
            try:
                df = pd.read_csv(os.path.join(DATA_FOLDER, file))
                data[file] = df.to_dict(orient='records')
            except Exception as e:
                data[file] = {'error': str(e)}
    
    return jsonify(data)

if __name__ == '__main__':
    app.run(debug=True)
