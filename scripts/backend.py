import hashlib
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

import mlx.core as mx
from common import MODEL, REVISION, ROOT, dump, now
from frida_decisions import MlxJudge
from huggingface_hub import snapshot_download

QUESTIONS = {
    'grade': {'type': 'choice', 'instructions': 'Какой грейд у специалиста по названию, опыту и обязанностям?',
              'criteria': {'junior': 'Junior, начинающий специалист или стажёр',
                           'middle': 'Middle, самостоятельный разработчик среднего уровня',
                           'senior': 'Senior, старший опытный разработчик, эксперт',
                           'lead': 'Lead, тимлид, руководитель команды разработки'}},
    'work_format': {'type': 'choice', 'instructions': 'Какой формат работы предлагает работодатель? При выборе предпочти полностью удалённый.',
                    'criteria': {'офис': 'Предлагают работать в офисе работодателя',
                                 'гибрид': 'Гибридный формат, нужно чередовать посещение офиса и работу из дома',
                                 'удалённо': 'Разрешают работать полностью удалённо, из дома, в том числе по выбору',
                                 'не указано': 'Условия о месте работы отсутствуют, формат не назван'}}
}


def split_text(text):
    tokens = model.text.tokenizer.encode(text, add_special_tokens=False)
    if len(tokens.ids) <= 360:
        return [text]
    result = []
    start = 0
    while start < len(tokens.ids):
        end = min(start+360, len(tokens.ids))
        left = tokens.offsets[start][0] if start else 0
        right = tokens.offsets[end-1][1] if end < len(tokens.ids) else len(text)
        result.append(text[left:right])
        if end == len(tokens.ids):
            break
        start = end-40
    return result


def predict(row):
    parts = split_text(row['description']) if row['chunks'] else [row['description']]
    choices = []
    for part in parts:
        state = row['name'] + '\n' + part
        request = {'state': state, 'questions': {key: QUESTIONS[key] for key in row['questions']}}
        tokens = len(model.text.tokenizer.encode(state, add_special_tokens=False).ids)
        if row['chunks'] and tokens > 512:
            raise ValueError('Part exceeds context')
        answers = model(request)['answers']
        choices.append({'tokens': tokens, **{k: v['choice'] for k, v in answers.items()}})
    return {'choices': choices, 'model': MODEL}


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        row = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        result = dump(predict(row)).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(result)))
        self.end_headers()
        self.wfile.write(result)

    def log_message(self, *args):
        pass


if __name__ == '__main__':
    folder = ROOT / 'tmp/frida'
    for name, sha in [('model.safetensors', '70a8cb915323c072f549f46b0f89c57a83b54128458e3cc7178a7bc3c013de5f'),
                      ('head.safetensors', 'e822115e760c243d9b36010573efadc2e29c315323cccdbd5597a4f6dbd74f91')]:
        if not (folder / name).exists():
            snapshot_download(MODEL, revision=REVISION, local_dir=folder, allow_patterns=['*.json', '*.safetensors'])
        with (folder / name).open('rb') as stream:
            assert hashlib.file_digest(stream, 'sha256').hexdigest() == sha
    mx.set_cache_limit(256 * 1024**2)
    model = MlxJudge.from_pretrained(folder, dtype=mx.bfloat16, state_max=512, state_cache_mb=0, compile_encoder=False)
    print(now(), MODEL, REVISION, 'MLX bfloat16 state_max=512 cache=off compile=False allocator_cache=256MiB', flush=True)
    HTTPServer(('127.0.0.1', 18077), Handler).serve_forever()
