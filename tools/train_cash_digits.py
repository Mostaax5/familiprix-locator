"""Optional, offline build. python tools/train_cash_digits.py path/to/mnist.npz

Uses the Keras MNIST archive (Y. LeCun, C. Cortes and C. Burges):
https://storage.googleapis.com/tensorflow/tf-keras-datasets/mnist.npz
Only the resulting model parameters are used by the browser, never the samples.
"""
import hashlib
from pathlib import Path
import sys

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F


def augment(x):
    theta = torch.eye(2, 3).repeat(len(x), 1, 1)
    theta += torch.randn_like(theta) * torch.tensor([.08, .09, .065])
    x = F.grid_sample(x, F.affine_grid(theta, x.shape, align_corners=False),
                      align_corners=False)
    # Thin pen lines and heavier markers.
    weight = torch.rand(len(x), 1, 1, 1) * 1.6 - .78
    edge = torch.where(weight > 0, F.max_pool2d(x, 3, 1, 1),
                       -F.max_pool2d(-x, 3, 1, 1))
    return torch.lerp(x, edge, weight.abs())


def train(path):
    if hashlib.sha256(path.read_bytes()).hexdigest() != "731c5ac602752760c8e48fbffcf8c3b850d9dc2a2aedcf2cc48468fc17b673d1":
        raise ValueError("Expected the Keras MNIST archive.")
    torch.set_num_threads(5)
    torch.manual_seed(413)
    data = np.load(path)
    x = torch.from_numpy(data["x_train"])[:, None].float() / 255
    y = torch.from_numpy(data["y_train"]).long()
    test = torch.from_numpy(data["x_test"])[:, None].float() / 255
    answers = torch.from_numpy(data["y_test"])
    model = nn.Sequential(
        nn.Conv2d(1, 8, 5, padding=2), nn.ReLU(), nn.MaxPool2d(2),
        nn.Conv2d(8, 16, 5, padding=2), nn.ReLU(), nn.MaxPool2d(2),
        nn.Flatten(), nn.Linear(784, 48), nn.ReLU(), nn.Dropout(.15), nn.Linear(48, 10),
    ).to(memory_format=torch.channels_last)
    optimizer = torch.optim.AdamW(model.parameters(), lr=.003)
    for epoch in range(7):
        if epoch == 5:
            optimizer.param_groups[0]["lr"] = .0008
        model.train()
        for ids in torch.randperm(len(x)).split(256):
            optimizer.zero_grad()
            F.cross_entropy(model(augment(x[ids])), y[ids]).backward()
            optimizer.step()
        model.eval()
        with torch.no_grad():
            predicted = torch.cat([model(batch).argmax(1) for batch in test.split(256)])
            print(epoch + 1, int((predicted == answers).sum()), "of", len(answers), flush=True)
    target = Path(__file__).resolve().parents[1] / "static" / "cash" / "digits.bin"
    target.parent.mkdir(exist_ok=True)
    with target.open("wb") as output:
        for param in model.parameters():
            output.write(param.detach().numpy().astype("<f4").tobytes())


if __name__ == "__main__":
    train(Path(sys.argv[1]))
