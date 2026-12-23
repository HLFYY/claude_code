# 在mcd/tools下执行：
# mitmdump -s python/mitm_d.py --listen-port 8082 -q -w mitm/cap_20261201_replaced/flows_replaced_261204-1600.mitm
def request(flow):
    request = flow.request
    d = request.headers.get('d', "")
    if d:
        print(flow.request.url, d)
        # request.headers["d"] = "BGWYPmvMb1jLcbqXzptPOkR635VYx2NnnW8SXmgNpBDBHXTXLmqiGBMZTudm7RB1CYEwDsNwVQgz+02ipGziiIQ=="
        # request.headers["d"] = "BrOvi407iGPsdo/b5bePsHksA+hrEo57Dc6j8jKJMbTjXZtPqEiBzZCfXIJSfKxPuqk0+HIkSyWKyuvEoZ0tl3A=="
        # 261215
        # request.headers["d"] = "Bxu3CvKx0DUJPxsi4E9OkR1J4yS1mmrILHa7zbDz3pq4RDz2++sdZPVxVZMNR5JI87JaaBxNlwToH5eBcktz7Ww=="
        # 261217
        # request.headers["d"] = "Bxhr7+COmIzLCRiDfKgWQmVRFHs7R79yxdXRujk3/hH5BpUpIjNgqAs6+FNH3NuyiJTiSTLEdqFQbIXTRLWsD1A=="
        # 261218
        request.headers["d"] = "BQuOEAsllN5QiFtjdIiFg9/O6CHwMI7C07XvoN9+HdI7Mlao3rLOoBECXo+VrMlBOdLZLNKH801sVreQgcWZhIQ=="
        print(request.headers["d"])
        # del request.headers["d"]
