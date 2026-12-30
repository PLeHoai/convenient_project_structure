package com.convpack.app_construct.news.usecase;

import com.convpack.app_construct.news.controller.dto.CreateMyNewReq;
import com.convpack.app_construct.news.repo.model.MyNew;
import com.convpack.user.CvpUserInfo;

import java.time.OffsetDateTime;

public interface UcCreateMyNewByUser
{
    MyNew create(CreateMyNewReq req, CvpUserInfo userInfo, OffsetDateTime reqTime);
}
