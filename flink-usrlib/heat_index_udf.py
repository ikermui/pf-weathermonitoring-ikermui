from pyflink.table.udf import ScalarFunction, udf

class HeatIndex(ScalarFunction):
    def open(self, function_context):
        import joblib
        import os
        model_path = os.path.join(os.path.dirname(__file__), 'heat_model.joblib')
        self.model = joblib.load(model_path)

    def eval(self, temperature, humidity):
        if temperature is None or humidity is None:
            return None
        prediction = self.model.predict([[temperature, humidity]])
        return float(prediction[0])

heat_index = udf(HeatIndex(), result_type='DOUBLE', func_type='general')